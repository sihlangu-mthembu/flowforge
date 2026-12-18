"""Tests for FlowForge v2 U1 (Workbench Bridge), U3 (Email In/Out), U5 (LiteLLM + Fallbacks), and U6 (Auto-BGE + 30-Q RAG Eval)."""

from __future__ import annotations

import asyncio
import base64
import email.message
import json
import os
import sys
import tempfile
import threading
import types
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import cli  # noqa: E402
from flowforge.email_triggers import markdown_to_html, set_imap_client_factory  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.llm import COST_OVERRIDES, call_llm_with_fallbacks, estimate_cost_usd, set_cost_override  # noqa: E402
from flowforge.rag import resolve_embedding_provider  # noqa: E402
from flowforge.rag_eval import run_retrieval_eval  # noqa: E402
from flowforge.storage import Store  # noqa: E402
from flowforge.tools import execute_allowlisted_tool, import_workbench_catalog, load_tools_allowlist  # noqa: E402


class _FakeIMAPServer:
    """In-process IMAP stub supporting UID search/fetch/store/copy/expunge."""

    def __init__(self, messages: dict[str, bytes]) -> None:
        self.messages = dict(messages)
        self.seen_marked: list[str] = []
        self.moved: list[tuple[str, str]] = []
        self.logged_in = False

    def login(self, user: str, pw: str):
        self.logged_in = True
        return ("OK", [b"Logged in"])

    def select(self, folder: str):
        return ("OK", [str(len(self.messages)).encode()])

    def uid(self, cmd: str, *args):
        c = cmd.lower()
        if c == "search":
            return ("OK", [" ".join(sorted(self.messages.keys())).encode()])
        if c == "fetch":
            uid = str(args[0])
            raw = self.messages.get(uid, b"")
            return ("OK", [(b"RFC822", raw)])
        if c == "store":
            uid = str(args[0])
            flags = str(args[2])
            if "Seen" in flags:
                self.seen_marked.append(uid)
            return ("OK", [b"Stored"])
        if c == "copy":
            self.moved.append((str(args[0]), str(args[1])))
            return ("OK", [b"Copied"])
        return ("NO", [])

    def expunge(self):
        return ("OK", [])

    def logout(self):
        return ("BYE", [])


class _MockGraphDeltaHandler(BaseHTTPRequestHandler):
    poll_count = 0

    def do_GET(self):
        if self.path.startswith("/me/mailFolders/inbox/messages/delta"):
            _MockGraphDeltaHandler.poll_count += 1
            if "deltatoken=done" in self.path:
                body = {"value": [], "@odata.deltaLink": f"http://{self.headers['Host']}/me/mailFolders/inbox/messages/delta?deltatoken=done"}
            else:
                body = {
                    "value": [
                        {
                            "id": "gmsg_1",
                            "internetMessageId": "<gmsg-1@partner.co.za>",
                            "subject": "Manager Fee Invoice Q4",
                            "from": {"emailAddress": {"address": "billing@manager.co.za"}},
                            "hasAttachments": True,
                            "body": {"content": "Please see attached Q4 invoice."},
                        }
                    ],
                    "@odata.deltaLink": f"http://{self.headers['Host']}/me/mailFolders/inbox/messages/delta?deltatoken=done",
                }
        elif self.path.startswith("/me/messages/gmsg_1/attachments"):
            body = {
                "value": [
                    {
                        "name": "q4_fee.pdf",
                        "contentType": "application/pdf",
                        "contentBytes": base64.b64encode(b"%PDF-1.4 fake fee invoice").decode("ascii"),
                    }
                ]
            }
        else:
            body = {"value": []}
        raw = json.dumps(body).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, fmt, *args):
        return


def _make_email_with_pdf(sender: str, subject: str, msg_id: str, pdf_name: str, pdf_bytes: bytes) -> bytes:
    m = email.message.EmailMessage()
    m["From"] = sender
    m["To"] = "ops@firm.co.za"
    m["Subject"] = subject
    m["Message-ID"] = msg_id
    m.set_content("Attached please find invoice PDF.")
    m.add_attachment(pdf_bytes, maintype="application", subtype="pdf", filename=pdf_name)
    return m.as_bytes()


class TestU1U3U5U6(unittest.TestCase):
    def test_u1_all_12_workbench_tools_file_adapter_env_isolation_and_catalog_import(self) -> None:
        catalog = load_tools_allowlist()
        expected_12 = {
            "mandate_check",
            "data_quality_monitor",
            "fee_verifier",
            "custodian_recon",
            "reporting_kit",
            "valuation_review",
            "pm_docs",
            "invoice_capture",
            "extractkit",
            "ddq_reader",
            "kyc_check",
            "meeting_brief",
        }
        self.assertTrue(expected_12.issubset(set(catalog.keys())))

        # Valid payloads -> ok (0); Breach payloads -> blocked (2); Empty payloads -> NEVER ok!
        valid_samples = {
            "mandate_check": [{"max_single_issuer_pct": 5.0, "mandate_cap_pct": 10.0}],
            "data_quality_monitor": [{"fund": "Balanced", "nav": 5000000}],
            "fee_verifier": [{"nav": 120000000, "mandate_bps": 45, "billed_fee": 45000.0}],
            "custodian_recon": [{"isin": "ZAE000001", "internal_qty": 100, "custodian_qty": 100}],
            "reporting_kit": [{"fund": "Balanced", "return_pct": 1.85}],
            "valuation_review": [{"prior_value": 1000, "market_value": 1040}],
            "pm_docs": [{"doc_type": "capital_call", "amount": 250000}],
            "invoice_capture": [{"invoice_number": "INV-1", "subtotal": 1000, "vat": 150, "total": 1150}],
            "extractkit": [{"text": "Invoice total R1,150.00"}],
            "ddq_reader": [{"questions": ["Describe your disaster recovery plan."]}],
            "kyc_check": [{"entity_name": "Acme Asset Mgmt", "fica_verified": True, "sanctioned": False}],
            "meeting_brief": [{"transcript": "Agreed to rebalance equity exposure before Friday."}],
        }
        for tname, sample in valid_samples.items():
            port_ok, rec_ok = asyncio.run(execute_allowlisted_tool(tname, sample))
            self.assertEqual(port_ok, "ok", f"{tname} failed on valid sample: {rec_ok}")
            port_empty, _ = asyncio.run(execute_allowlisted_tool(tname, []))
            self.assertNotEqual(port_empty, "ok", f"{tname} failed open on empty input!")

        # Breach examples -> blocked (2)
        p_fee_blk, _ = asyncio.run(execute_allowlisted_tool("fee_verifier", [{"nav": 120000000, "mandate_bps": 45, "billed_fee": 90000.0}]))
        self.assertEqual(p_fee_blk, "blocked")
        p_kyc_blk, _ = asyncio.run(execute_allowlisted_tool("kyc_check", [{"entity_name": "BadCo", "sanctioned": True}]))
        self.assertEqual(p_kyc_blk, "blocked")

        # Strict env_allow isolation + missing/corrupt output -> error (never ok!)
        with tempfile.TemporaryDirectory() as tmp:
            tdir = Path(tmp)
            env_script = tdir / "check_env.py"
            env_script.write_text(
                "import json, os, sys\n"
                "from pathlib import Path\n"
                "out = {'allowed': os.getenv('ALLOWED_VAR'), 'leaked': os.getenv('SUPER_SECRET_HOST_VAR')}\n"
                "Path(sys.argv[1]).write_text(json.dumps(out), encoding='utf-8')\n",
                encoding="utf-8",
            )
            bad_out_script = tdir / "bad_out.py"
            bad_out_script.write_text(
                "import sys\nfrom pathlib import Path\nPath(sys.argv[1]).write_text('{not valid json', encoding='utf-8')\n",
                encoding="utf-8",
            )
            custom_toml = tdir / "tools.toml"
            custom_toml.write_text(
                '[tools.env_probe]\n'
                'command = ["{python}", "check_env.py", "{out.res}"]\n'
                'cwd = "."\n'
                'env_allow = ["ALLOWED_VAR"]\n'
                'outputs = [{name = "res", path = "env.json", parse = "json"}]\n\n'
                '[tools.corrupt_out]\n'
                'command = ["{python}", "bad_out.py", "{out.res}"]\n'
                'cwd = "."\n'
                'outputs = [{name = "res", path = "bad.json", parse = "json"}]\n\n'
                '[tools.missing_out]\n'
                'command = ["{python}", "-c", "print(1)"]\n'
                'cwd = "."\n'
                'outputs = [{name = "res", path = "never_written.json", parse = "json"}]\n',
                encoding="utf-8",
            )
            with patch.dict(os.environ, {"ALLOWED_VAR": "yes_ok", "SUPER_SECRET_HOST_VAR": "NEVER_LEAK"}):
                p_env, r_env = asyncio.run(execute_allowlisted_tool("env_probe", [{}], toml_path=custom_toml))
                self.assertEqual(p_env, "ok")
                self.assertEqual(r_env["allowed"], "yes_ok")
                self.assertIsNone(r_env["leaked"])

            p_cor, r_cor = asyncio.run(execute_allowlisted_tool("corrupt_out", [{}], toml_path=custom_toml))
            self.assertEqual(p_cor, "error")
            self.assertIn("Failed to parse", r_cor["error"])

            p_mis, r_mis = asyncio.run(execute_allowlisted_tool("missing_out", [{}], toml_path=custom_toml))
            self.assertEqual(p_mis, "error")
            self.assertIn("not created", r_mis["error"])

            # Catalog YAML import via CLI
            cat_yaml = tdir / "tools.yaml"
            cat_yaml.write_text(
                "tools:\n"
                "  - id: fee-verifier\n"
                "    name: Fee Verifier\n"
                "    description: Checks manager fee invoices\n"
                "    checks:\n"
                "      - fee scale bps\n"
                "      - VAT 15%\n",
                encoding="utf-8",
            )
            plug_out = tdir / "plugins"
            rc = cli.main(["tools", "import-catalog", str(cat_yaml), "--plugins-dir", str(plug_out)])
            self.assertEqual(rc, 0)
            self.assertTrue((plug_out / "workbench_fee_verifier.py").exists())
            self.assertIn("fee scale bps", (plug_out / "workbench_fee_verifier.py").read_text(encoding="utf-8"))

    def test_u3_imap_trigger_graph_delta_trigger_and_threaded_markdown_reply(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "u3.db")

            # 1) IMAP trigger with 2 PDF emails: first poll ingests both, second poll ingests 0!
            raw_emails = {
                "101": _make_email_with_pdf("vendor1@acme.co.za", "Invoice #1", "<m1@acme>", "inv1.pdf", b"%PDF-1.4 inv1"),
                "102": _make_email_with_pdf("vendor2@acme.co.za", "Invoice #2", "<m2@acme>", "inv2.pdf", b"%PDF-1.4 inv2"),
            }
            fake_imap = _FakeIMAPServer(raw_emails)
            set_imap_client_factory(lambda host, port, ssl: fake_imap)
            try:
                wf_imap = {
                    "id": "wf_imap_in",
                    "name": "IMAP Invoice Ingest",
                    "nodes": [
                        {
                            "id": "im1",
                            "type": "imap_trigger",
                            "name": "Poll Inbox",
                            "config": {
                                "host": "imap.local",
                                "username": "ops",
                                "password": "pw",
                                "has_attachment": True,
                                "post_action": "mark_read",
                            },
                        },
                        {"id": "im2", "type": "no_op", "name": "Process", "config": {}},
                    ],
                    "edges": [{"id": "e1", "source": "im1", "sourceHandle": "main", "target": "im2"}],
                }
                r1 = asyncio.run(run_workflow(wf_imap, {}, store=store))
                self.assertEqual(r1["status"], "success")
                msgs = r1["node_results"]["im1"]["outputs"]["main"]
                self.assertEqual(len(msgs), 2)
                self.assertEqual(msgs[0]["attachments"][0]["file_name"], "inv1.pdf")
                self.assertIn("data", msgs[0]["binary"])
                self.assertEqual(set(fake_imap.seen_marked), {"101", "102"})

                # Repeat poll with no new UIDs -> 0 emails emitted!
                r2 = asyncio.run(run_workflow(wf_imap, {}, store=store))
                self.assertEqual(r2["node_results"]["im1"]["output_count"], 0)
            finally:
                set_imap_client_factory(None)

            # 2) Microsoft Graph Mail Delta trigger with mock server
            _MockGraphDeltaHandler.poll_count = 0
            srv = HTTPServer(("127.0.0.1", 0), _MockGraphDeltaHandler)
            port = srv.server_address[1]
            th = threading.Thread(target=srv.serve_forever, daemon=True)
            th.start()
            try:
                store.save_credential("M365Mail", "oauth2", {"access_token": "tok_m365"})
                wf_g = {
                    "id": "wf_graph_mail",
                    "name": "Graph Mail Delta",
                    "nodes": [
                        {
                            "id": "gm1",
                            "type": "ms_graph_mail_trigger",
                            "name": "Outlook Delta",
                            "config": {"credential": "M365Mail", "has_attachment": True, "api_base_url": f"http://127.0.0.1:{port}"},
                        }
                    ],
                    "edges": [],
                }
                g1 = asyncio.run(run_workflow(wf_g, {}, store=store))
                self.assertEqual(g1["node_results"]["gm1"]["output_count"], 1)
                self.assertEqual(g1["node_results"]["gm1"]["outputs"]["main"][0]["attachments"][0]["file_name"], "q4_fee.pdf")

                # Second poll uses saved @odata.deltaLink -> 0 items!
                g2 = asyncio.run(run_workflow(wf_g, {}, store=store))
                self.assertEqual(g2["node_results"]["gm1"]["output_count"], 0)
            finally:
                srv.shutdown()
                srv.server_close()

            # 3) Outbound threaded reply + Markdown -> HTML conversion
            captured_msgs = []
            with patch("flowforge.integrations._send_smtp_sync", side_effect=lambda h, p, tls, u, pw, msg: captured_msgs.append(msg)):
                wf_reply = {
                    "id": "wf_email_reply",
                    "name": "Threaded Reply",
                    "nodes": [
                        {"id": "t1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"email": "client@fund.co.za", "message_id": "<orig-99@fund>", "references": "<root-1@fund>"}'}},
                        {
                            "id": "t2",
                            "type": "smtp_send",
                            "name": "Reply Email",
                            "config": {
                                "host": "localhost",
                                "to_addr": "{{ $json.email }}",
                                "subject": "Q4 Invoice",
                                "body": "# Approved\n- Verified **VAT 15%**",
                                "mode": "reply",
                                "in_reply_to": "{{ $json.message_id }}",
                                "references": "{{ $json.references }}",
                                "markdown_body": True,
                            },
                        },
                    ],
                    "edges": [{"id": "e1", "source": "t1", "sourceHandle": "main", "target": "t2"}],
                }
                rr = asyncio.run(run_workflow(wf_reply, {}, store=store))
                self.assertEqual(rr["status"], "success")
                self.assertEqual(len(captured_msgs), 1)
                sent = captured_msgs[0]
                self.assertEqual(sent["Subject"], "Re: Q4 Invoice")
                self.assertEqual(sent["In-Reply-To"], "<orig-99@fund>")
                self.assertIn("<root-1@fund>", sent["References"])
                self.assertIn("<orig-99@fund>", sent["References"])
                self.assertIn("<h1>Approved</h1>", markdown_to_html("# Approved\n- Verified **VAT 15%**"))
                self.assertIn("<strong>VAT 15%</strong>", sent.as_string())

    def test_u5_litellm_bedrock_cost_overrides_and_model_fallbacks(self) -> None:
        # Mock litellm module so test runs offline with zero external deps or AWS keys
        fake_litellm = types.ModuleType("litellm")
        fake_litellm.model_cost = {
            "bedrock/anthropic.claude-3-5-sonnet-20241022-v2:0": {
                "input_cost_per_token": 0.000003,
                "output_cost_per_token": 0.000015,
            }
        }
        fake_litellm.acompletion = AsyncMock(
            return_value={
                "choices": [{"message": {"content": "Bedrock analysis complete."}}],
                "usage": {"prompt_tokens": 1000, "completion_tokens": 500},
            }
        )
        fake_litellm.completion_cost = lambda completion_response=None: 0.0105

        with patch.dict(sys.modules, {"litellm": fake_litellm}):
            # Primary Ollama fails -> falls back to Bedrock via LiteLLM & records model_used!
            async def _fail_ollama(*args, **kwargs):
                raise ConnectionError("Ollama daemon offline")

            with patch("httpx.AsyncClient.post", side_effect=_fail_ollama):
                res = asyncio.run(
                    call_llm_with_fallbacks(
                        provider="ollama",
                        model="llama3.2",
                        user_prompt="Summarize Q4 NAV",
                        fallback_models="bedrock/anthropic.claude-3-5-sonnet-20241022-v2:0",
                    )
                )
            self.assertTrue(res["fallback_used"])
            self.assertEqual(res["text"], "Bedrock analysis complete.")
            self.assertEqual(res["model_used"], "bedrock/anthropic.claude-3-5-sonnet-20241022-v2:0")
            self.assertEqual(len(res["attempted_models"]), 2)
            self.assertAlmostEqual(res["usage"]["cost_usd"], 0.0105, places=5)

            # Manual cost override table takes precedence over litellm cost map
            try:
                set_cost_override("claude-3-5-sonnet", 1.0, 2.0)
                c_ovr = estimate_cost_usd("bedrock", "bedrock/anthropic.claude-3-5-sonnet-20241022-v2:0", 1_000_000, 1_000_000)
                self.assertAlmostEqual(c_ovr, 3.0, places=4)
            finally:
                COST_OVERRIDES.clear()

    def test_u6_auto_bge_warning_and_30_question_retrieval_eval_ci_gate(self) -> None:
        # Auto embedding provider warns cleanly when falling back to local_hash
        with patch.dict(os.environ, {"FLOWFORGE_OFFLINE_EMBEDDINGS": "1"}):
            prov, warn = resolve_embedding_provider("auto")
            self.assertEqual(prov, "local_hash")
            self.assertIsNotNone(warn)
            self.assertIn("local_hash", warn)

        # 30-question retrieval quality & citation verification CI gate!
        rep = run_retrieval_eval(min_recall_at_5=0.85, min_citation_pass=1.0)
        self.assertEqual(rep["total_questions"], 30)
        self.assertGreaterEqual(rep["recall_at_5"], 0.85, f"Recall@5 too low: {rep}")
        self.assertEqual(rep["citation_pass_rate"], 1.0)
        self.assertEqual(rep["hallucination_rejection_rate"], 1.0)
        self.assertTrue(rep["gate_passed"])


if __name__ == "__main__":
    unittest.main()
