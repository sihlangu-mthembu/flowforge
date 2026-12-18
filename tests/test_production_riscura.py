"""Tests for 'From Capable Demo to Production':
1. Real CLI tools bridge (config: inputs, text/file/csv outputs, per-tool exit-code maps + live golden runs on real repos' examples/).
2. Real distinct approvers via Microsoft Entra ID SSO / OS-user fallback + Evidence Pack approver chain.
3. pipeline_run node bridging nightly `pipeline` runner into FlowForge Review Queue.
4. Databricks SQL node (read-only by default), M365 SharePoint/Shared Mailbox actions & Databricks notebook export.
5. All 6 ready-made RisCura workflow templates instantiate and strictly validate.
"""

from __future__ import annotations

import asyncio
import http.server
import io
import json
import shutil
import sqlite3
import sys
import tempfile
import threading
import unittest
import zipfile
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import cli  # noqa: E402
import server  # noqa: E402
from flowforge.auth import SESSION_COOKIE_NAME, create_signed_session_token  # noqa: E402
from flowforge.binary import save_binary  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.platform_nodes import WORKSPACE_DIR, parse_pipeline_step_table  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402
from flowforge.tools import _resolve_cli_binary, execute_allowlisted_tool  # noqa: E402
from flowforge.validator import validate_workflow  # noqa: E402
from tests.test_helpers import local_test_client  # noqa: E402

TOOLS_REPOS_DIR = ROOT.parent / "tools_repos"
EXTRACTKIT_DIR = ROOT.parent / "extractkit"
HAS_REAL_TOOLS = (
    TOOLS_REPOS_DIR.exists()
    and (Path(_resolve_cli_binary("custodian-recon")).exists() or shutil.which("custodian-recon") is not None)
    and (Path(_resolve_cli_binary("fee-verifier")).exists() or shutil.which("fee-verifier") is not None)
    and (Path(_resolve_cli_binary("reporting-kit")).exists() or shutil.which("reporting-kit") is not None)
)
HAS_REAL_PIPELINE = (
    (TOOLS_REPOS_DIR / "pipeline" / "examples" / "pipeline.toml").exists()
    and (Path(_resolve_cli_binary("pipeline")).exists() or shutil.which("pipeline") is not None)
)


class _MockM365Handler(http.server.BaseHTTPRequestHandler):
    uploaded_payloads: list[tuple[str, bytes]] = []

    def do_GET(self) -> None:
        if "/mailFolders/Inbox/messages" in self.path:
            body = json.dumps({"value": [{"id": "m1", "subject": "Q3 Manager Fee Invoice", "from": "gp@alpha.co.za"}]}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif "/children" in self.path:
            body = json.dumps({"value": [{"id": "f1", "name": "custodian_d1.csv", "eTag": "v1"}, {"id": "f2", "name": "cash.csv", "eTag": "v1"}]}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif "/content" in self.path:
            body = b"isin,qty\nZAE000015889,1000\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/csv")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def do_PUT(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        _MockM365Handler.uploaded_payloads.append((self.path, raw))
        body = json.dumps({"id": "sp_item_99", "size": len(raw)}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return


class TestProductionRisCuraCapabilities(unittest.TestCase):
    def _with_temp_store(self):
        td = tempfile.TemporaryDirectory()
        db_path = Path(td.name) / "flowforge.db"
        st = Store(db_path)
        seed_if_empty(st)
        return td, db_path, st

    # --- Step 1 (Offline CI): config: inputs, file/text outputs, per-tool exit-code maps ---
    def test_step1_tools_bridge_config_inputs_file_outputs_and_custom_exit_maps(self) -> None:
        WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
        cfg_file = WORKSPACE_DIR / "test_bridge_cfg.toml"
        cfg_file.write_text('threshold = 42\n', encoding="utf-8")
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tdir = Path(tmp)
                script = tdir / "stub_tool.py"
                script.write_text(
                    "import pathlib, sys\n"
                    "cfg = pathlib.Path(sys.argv[1]).read_text(encoding='utf-8')\n"
                    "out_art = pathlib.Path(sys.argv[2])\n"
                    "out_art.write_bytes(b'PACK-BINARY-' + cfg.strip().encode('utf-8'))\n"
                    "print('Summary: checked threshold=42')\n"
                    "sys.exit(int(sys.argv[3]))\n",
                    encoding="utf-8",
                )
                toml_f = tdir / "tools.toml"
                toml_f.write_text(
                    "[tools.custom_exit_tool]\n"
                    f'command = ["{{python}}", "{script.as_posix()}", "{{in.settings}}", "{{out.pack}}", "{{item.code}}"]\n'
                    'cwd = "."\n'
                    'output_format = "text"\n'
                    "ok = [0]\n"
                    "warn = [1, 10]\n"
                    "block = [2, 20]\n"
                    'inputs = [{name = "settings", from = "config:test_bridge_cfg.toml"}]\n'
                    'outputs = [{name = "pack", path = "pack.docx", parse = "file"}]\n',
                    encoding="utf-8",
                )
                port_warn, item_warn = asyncio.run(
                    execute_allowlisted_tool("custom_exit_tool", [{"code": "10"}], toml_path=toml_f, execution_id="ex_step1_test")
                )
                self.assertEqual(port_warn, "warn")
                self.assertIn("pack", item_warn["binary"])
                self.assertIn("threshold=42", item_warn["stdout"])

                port_block, _ = asyncio.run(
                    execute_allowlisted_tool("custom_exit_tool", [{"code": "20"}], toml_path=toml_f, execution_id="ex_step1_test")
                )
                self.assertEqual(port_block, "blocked")
        finally:
            if cfg_file.exists():
                cfg_file.unlink()

    # --- Step 1 (Local Real CLIs): Golden runs on REAL custodian-recon, fee-verifier, reporting-kit, mandate-check, extractkit ---
    @unittest.skipUnless(HAS_REAL_TOOLS, "Real private CLI repos not installed in this environment")
    def test_step1_live_golden_runs_on_real_cli_tools_surface_planted_problems_to_review_queue(self) -> None:
        td, _db_path, st = self._with_temp_store()
        orig_store, orig_queue = server.store, server.job_queue
        server.store = st
        server.job_queue = JobQueue(lambda: server.store)
        try:
            # 1) Real custodian-recon on examples/ours_d1.csv vs custodian_d1.csv -> surfaces breaks into Review Queue!
            st.save_workflow(
                {
                    "id": "wf_real_custodian_golden",
                    "name": "Real Custodian Recon Golden",
                    "nodes": [
                        {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                        {"id": "n2", "type": "run_tool", "name": "Real Custodian Recon", "config": {"tool_name": "real_custodian_recon"}},
                        {"id": "n3", "type": "human_approval", "name": "Custodian Break Review", "config": {"title": "Real Custodian Breaks", "summary": "{{ $json.stdout }}"}},
                    ],
                    "edges": [
                        {"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"},
                        {"id": "e2", "source": "n2", "sourceHandle": "warn", "target": "n3"},
                        {"id": "e3", "source": "n2", "sourceHandle": "blocked", "target": "n3"},
                    ],
                }
            )
            # 2) Real fee-verifier on examples/batch.json -> catches planted R1,243,078.32 overbilling -> Review Queue!
            st.save_workflow(
                {
                    "id": "wf_real_fee_golden",
                    "name": "Real Fee Verifier Golden",
                    "nodes": [
                        {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                        {"id": "n2", "type": "run_tool", "name": "Real Fee Verifier", "config": {"tool_name": "real_fee_verifier"}},
                        {"id": "n3", "type": "human_approval", "name": "Fee Overbill Review", "config": {"title": "Real Fee Overbilling", "summary": "{{ $json.stdout }}"}},
                    ],
                    "edges": [
                        {"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"},
                        {"id": "e2", "source": "n2", "sourceHandle": "warn", "target": "n3"},
                    ],
                }
            )
            # 3) Real reporting-kit on examples/planted/settings.toml -> surfaces planted DRAFT -> Review Queue!
            st.save_workflow(
                {
                    "id": "wf_real_reporting_golden",
                    "name": "Real Reporting-Kit Golden",
                    "nodes": [
                        {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                        {"id": "n2", "type": "run_tool", "name": "Real Reporting Kit", "config": {"tool_name": "real_reporting_kit"}},
                        {"id": "n3", "type": "human_approval", "name": "DRAFT Pack Review", "config": {"title": "Real Reporting-Kit DRAFT", "summary": "{{ $json.stdout }}"}},
                    ],
                    "edges": [
                        {"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"},
                        {"id": "e2", "source": "n2", "sourceHandle": "warn", "target": "n3"},
                    ],
                }
            )
            with local_test_client() as client:
                r_cr = client.post(
                    "/api/workflows/wf_real_custodian_golden/run",
                    json={
                        "payload": {
                            "ours": str(TOOLS_REPOS_DIR / "custodian-recon" / "examples" / "ours_d1.csv"),
                            "custodian": str(TOOLS_REPOS_DIR / "custodian-recon" / "examples" / "custodian_d1.csv"),
                            "today": "2026-12-14",
                        }
                    },
                )
                self.assertEqual(r_cr.status_code, 200)
                self.assertEqual(r_cr.json()["status"], "waiting")

                r_fv = client.post(
                    "/api/workflows/wf_real_fee_golden/run",
                    json={"payload": {"batch": str(TOOLS_REPOS_DIR / "fee-verifier" / "examples" / "batch.json")}},
                )
                self.assertEqual(r_fv.status_code, 200)
                self.assertEqual(r_fv.json()["status"], "waiting")
                self.assertIn("overcharged", r_fv.json()["node_results"]["n2"]["outputs"]["warn"][0]["stdout"].lower())

                r_rk = client.post(
                    "/api/workflows/wf_real_reporting_golden/run",
                    json={"payload": {"settings": str(TOOLS_REPOS_DIR / "reporting-kit" / "examples" / "planted" / "settings.toml")}},
                )
                self.assertEqual(r_rk.status_code, 200)
                self.assertEqual(r_rk.json()["status"], "waiting")
                self.assertIn("DRAFT", r_rk.json()["node_results"]["n2"]["outputs"]["warn"][0]["stdout"])

                # All 3 planted problems surfaced cleanly into the FlowForge Review Queue!
                rq = client.get("/api/review-queue").json()
                self.assertEqual(rq["count"], 3)

            # 4) Real extractkit CLI (good -> ok, bad -> blocked)
            if (EXTRACTKIT_DIR / "examples" / "capital_call.pdf").exists():
                p_ok, _ = asyncio.run(
                    execute_allowlisted_tool(
                        "real_extractkit",
                        [
                            {
                                "document": str(EXTRACTKIT_DIR / "examples" / "capital_call.pdf"),
                                "doc_type": "capital_call",
                                "answer": str(EXTRACTKIT_DIR / "examples" / "answers" / "capital_call_good.json"),
                            }
                        ],
                    )
                )
                self.assertEqual(p_ok, "ok")
                p_bad, _ = asyncio.run(
                    execute_allowlisted_tool(
                        "real_extractkit",
                        [
                            {
                                "document": str(EXTRACTKIT_DIR / "examples" / "capital_call.pdf"),
                                "doc_type": "capital_call",
                                "answer": str(EXTRACTKIT_DIR / "examples" / "answers" / "capital_call_bad.json"),
                            }
                        ],
                    )
                )
                self.assertEqual(p_bad, "blocked")
        finally:
            server.store = orig_store
            server.job_queue = orig_queue
            td.cleanup()

    # --- Step 2: Real Distinct People (Entra ID SSO + Local OS Label + Evidence Pack Approver Chain) ---
    def test_step2_entra_distinct_approvers_maker_blocked_and_evidence_approver_chain(self) -> None:
        td, _db_path, st = self._with_temp_store()
        orig_store, orig_queue = server.store, server.job_queue
        server.store = st
        server.job_queue = JobQueue(lambda: server.store)
        try:
            st.save_workflow(
                {
                    "id": "wf_entra_4eyes",
                    "name": "Entra Four-Eyes Gate",
                    "nodes": [
                        {"id": "e1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"started_by": "alice@riscura.example.com", "amount": 250000}'}},
                        {
                            "id": "e2",
                            "type": "human_approval",
                            "name": "Four-Eyes Signoff",
                            "config": {
                                "title": "Approve R250k Payment",
                                "summary": "Four-eyes sign-off required",
                                "required_approvers": 2,
                                "started_by": "{{ $json.started_by }}",
                            },
                        },
                        {"id": "e3", "type": "set_fields", "name": "Released", "config": {"fields": '{"released": true}', "keep_existing": True}},
                    ],
                    "edges": [
                        {"id": "ed1", "source": "e1", "sourceHandle": "main", "target": "e2"},
                        {"id": "ed2", "source": "e2", "sourceHandle": "approved", "target": "e3"},
                    ],
                }
            )
            key = st.signing_key()
            tok_alice = create_signed_session_token(key, email="alice@riscura.example.com", name="Alice Maker", oid="oid-alice")
            tok_bob = create_signed_session_token(key, email="bob@riscura.example.com", name="Bob Ops", oid="oid-bob")
            tok_carol = create_signed_session_token(key, email="carol@riscura.example.com", name="Carol Risk", oid="oid-carol")

            with local_test_client() as client:
                # Local unauthenticated fallback explicitly labeled "local, not four-eyes"
                me_local = client.get("/api/auth/me").json()
                self.assertEqual(me_local["source"], "local_os")
                self.assertEqual(me_local["label"], "local, not four-eyes")
                self.assertFalse(me_local["four_eyes_eligible"])

                # Signed Entra ID session returns verified identity
                me_bob = client.get("/api/auth/me", headers={"X-FlowForge-Session": tok_bob}).json()
                self.assertEqual(me_bob["source"], "entra_id")
                self.assertEqual(me_bob["email"], "bob@riscura.example.com")
                self.assertTrue(me_bob["four_eyes_eligible"])

                run = client.post("/api/workflows/wf_entra_4eyes/run", json={}).json()
                self.assertEqual(run["status"], "waiting")
                ex_id = run["id"]
                w_tok = client.get("/api/review-queue?workflow_id=wf_entra_4eyes").json()["items"][0]["token"]

                # Maker Alice CANNOT approve her own run even if she types someone else's name in the form!
                r_maker = client.post(
                    f"/approve/{ex_id}/{w_tok}",
                    json={"decision": "approved", "approver": "Fake Impersonator"},
                    headers={"X-FlowForge-Session": tok_alice},
                )
                self.assertEqual(r_maker.status_code, 403)

                # Bob approves once -> 202 (1 of 2), identity taken from Entra ID not typed field!
                r_b1 = client.post(
                    f"/approve/{ex_id}/{w_tok}",
                    json={"decision": "approved", "approver": "Ignored Typed Name", "comment": "Ops verified"},
                    headers={"X-FlowForge-Session": tok_bob},
                )
                self.assertEqual(r_b1.status_code, 202)
                self.assertEqual(r_b1.json()["approvals_received"], 1)
                self.assertEqual(r_b1.json()["identity_source"], "entra_id")

                # Bob approving a second time (even typing "Carol"!) is refused 409 — counts once!
                r_b2 = client.post(
                    f"/approve/{ex_id}/{w_tok}",
                    json={"decision": "approved", "approver": "Carol Risk"},
                    headers={"X-FlowForge-Session": tok_bob},
                )
                self.assertEqual(r_b2.status_code, 409)

                # Carol (distinct signed-in identity) completes four-eyes -> 200 success!
                r_c = client.post(
                    f"/approve/{ex_id}/{w_tok}",
                    json={"decision": "approved", "comment": "Risk cleared"},
                    headers={"X-FlowForge-Session": tok_carol},
                )
                self.assertEqual(r_c.status_code, 200)
                self.assertEqual(r_c.json()["status"], "success")

                # Evidence Pack MUST list distinct identities & approver_chain!
                ep = client.get(f"/api/executions/{ex_id}/evidence-pack")
                self.assertEqual(ep.status_code, 200)
                with zipfile.ZipFile(io.BytesIO(ep.content), "r") as zf:
                    ap_json = json.loads(zf.read("approvals.json").decode("utf-8"))
                self.assertEqual(ap_json["distinct_identities"], ["entra:oid-bob", "entra:oid-carol"])
                self.assertEqual(len(ap_json["approver_chain"]), 2)
                self.assertTrue(all(x["identity_source"] == "entra_id" for x in ap_json["approver_chain"]))
                self.assertTrue(all(x["item_version"] for x in ap_json["approver_chain"]))
        finally:
            server.store = orig_store
            server.job_queue = orig_queue
            td.cleanup()

    # --- Step 3: pipeline_run Node (step table parsing + real pipeline execution routing WARN/BLOCKED to review) ---
    def test_step3_pipeline_run_step_table_and_review_routing(self) -> None:
        sample_md = (
            "| Step | Status | Exit |\n"
            "|------|--------|-----:|\n"
            "| data-checks | done | 0 |\n"
            "| custodian-recon | WARN | 1 |\n"
            "| mandate-check | BLOCKED | 2 |\n"
            "| client-pack | skipped | |\n"
        )
        parsed = parse_pipeline_step_table(sample_md)
        self.assertEqual(len(parsed), 4)
        self.assertEqual(parsed[1], {"step": "custodian-recon", "status": "WARN", "exit_code": 1})
        self.assertEqual(parsed[2], {"step": "mandate-check", "status": "BLOCKED", "exit_code": 2})

        if HAS_REAL_PIPELINE:
            wf_pipe = {
                "id": "wf_real_pipeline",
                "name": "Nightly Pipeline Bridge",
                "nodes": [
                    {"id": "p1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                    {
                        "id": "p2",
                        "type": "pipeline_run",
                        "name": "Run Nightly Pipeline",
                        "config": {"pipeline_file": str(TOOLS_REPOS_DIR / "pipeline" / "examples" / "pipeline.toml")},
                    },
                ],
                "edges": [{"id": "pe1", "source": "p1", "sourceHandle": "main", "target": "p2"}],
            }
            rec = asyncio.run(run_workflow(wf_pipe, {}))
            self.assertEqual(rec["status"], "success")
            rev = rec["node_results"]["p2"]["outputs"].get("review") or []
            self.assertEqual(len(rev), 1)
            self.assertTrue(len(rev[0]["attention_steps"]) >= 1)
            self.assertIn("summary", rev[0]["binary"])

    # --- Step 4: Databricks SQL, M365 SharePoint/Shared Mailbox & Databricks Notebook Export ---
    def test_step4_databricks_sql_m365_sharepoint_and_databricks_export(self) -> None:
        td, _db_path, st = self._with_temp_store()
        orig_store, orig_queue = server.store, server.job_queue
        server.store = st
        server.job_queue = JobQueue(lambda: server.store)
        WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
        mock_db_name = f"dbx_mock_{Path(td.name).name}.db"
        mock_db = WORKSPACE_DIR / mock_db_name
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MockM365Handler)
        port = srv.server_address[1]
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            _MockM365Handler.uploaded_payloads = []
            conn = sqlite3.connect(mock_db)
            conn.execute("CREATE TABLE positions (fund TEXT, nav REAL)")
            conn.execute("INSERT INTO positions VALUES ('Balanced', 500000000.0)")
            conn.commit()
            conn.close()

            # 1) databricks_sql read-only blocks writes, runs SELECT via local mock, and exports to Databricks Notebook!
            wf_dbx = {
                "id": "wf_dbx_test",
                "name": "Governed Positions Query",
                "nodes": [
                    {"id": "d1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                    {
                        "id": "d2",
                        "type": "databricks_sql",
                        "name": "Read Positions",
                        "config": {"query": "SELECT fund, nav FROM positions", "read_only": True, "mock_sqlite_db": mock_db_name},
                    },
                ],
                "edges": [{"id": "de1", "source": "d1", "sourceHandle": "main", "target": "d2"}],
            }
            st.save_workflow(wf_dbx)
            res = asyncio.run(run_workflow(wf_dbx, {}, store=st))
            self.assertEqual(res["status"], "success")
            self.assertEqual(res["node_results"]["d2"]["outputs"]["main"][0]["fund"], "Balanced")

            # Read-only guard refuses DELETE
            wf_dbx_bad = {**wf_dbx, "nodes": [wf_dbx["nodes"][0], {**wf_dbx["nodes"][1], "config": {**wf_dbx["nodes"][1]["config"], "query": "DELETE FROM positions"}}]}
            res_bad = asyncio.run(run_workflow(wf_dbx_bad, {}, store=st))
            self.assertEqual(res_bad["status"], "error")
            self.assertIn("read-only", res_bad["error"].lower())

            # Databricks notebook export via API + CLI
            with local_test_client() as client:
                nb = client.get("/api/workflows/wf_dbx_test/export-databricks")
                self.assertEqual(nb.status_code, 200)
                self.assertIn("# Databricks notebook source", nb.text)
                self.assertIn("# COMMAND ----------", nb.text)
                self.assertIn("spark.sql(", nb.text)
                self.assertIn("dbutils.secrets.get", nb.text)
            nb_out = Path(td.name) / "job.py"
            self.assertEqual(cli.main(["--db", str(_db_path), "export-databricks", "wf_dbx_test", "-o", str(nb_out)]), 0)
            self.assertTrue(nb_out.exists())

            # 2) M365 SharePoint watch/download/upload + Outlook shared mailbox
            bmeta = save_binary("ex_sp_up", b"pack-bytes", "pack.docx")
            wf_m365 = {
                "id": "wf_m365_riscura",
                "name": "M365 SharePoint & Shared Mailbox",
                "nodes": [
                    {"id": "m1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                    {
                        "id": "m2",
                        "type": "ms_graph",
                        "name": "Shared Mailbox",
                        "config": {"operation": "outlook_shared_mailbox_list", "shared_mailbox": "fees@riscura.example.com", "access_token": "tok", "api_base_url": f"http://127.0.0.1:{port}"},
                    },
                    {
                        "id": "m3",
                        "type": "ms_graph",
                        "name": "Watch SharePoint",
                        "config": {"operation": "sharepoint_watch_folder", "site_id": "site1", "drive_path": "Custodian", "access_token": "tok", "api_base_url": f"http://127.0.0.1:{port}"},
                    },
                    {
                        "id": "m4",
                        "type": "ms_graph",
                        "name": "Download SharePoint",
                        "config": {"operation": "sharepoint_download_file", "site_id": "site1", "drive_path": "Custodian/custodian_d1.csv", "access_token": "tok", "api_base_url": f"http://127.0.0.1:{port}"},
                    },
                    {
                        "id": "m5",
                        "type": "ms_graph",
                        "name": "Upload SharePoint",
                        "config": {"operation": "sharepoint_upload_file", "site_id": "site1", "drive_path": "Published/pack.docx", "access_token": "tok", "api_base_url": f"http://127.0.0.1:{port}"},
                    },
                ],
                "edges": [
                    {"id": "me1", "source": "m1", "sourceHandle": "main", "target": "m2"},
                    {"id": "me2", "source": "m2", "sourceHandle": "main", "target": "m3"},
                    {"id": "me3", "source": "m3", "sourceHandle": "main", "target": "m4"},
                    {"id": "me4", "source": "m4", "sourceHandle": "main", "target": "m5"},
                ],
            }
            rm1 = asyncio.run(run_workflow(wf_m365, {}, store=st, execution_id="ex_sp_up", trigger_payload={"binary": {"data": bmeta}}))
            self.assertEqual(rm1["status"], "success")
            self.assertEqual(len(rm1["node_results"]["m2"]["outputs"]["main"][0]["messages"]), 1)
            self.assertEqual(rm1["node_results"]["m3"]["outputs"]["main"][0]["count"], 2)
            self.assertEqual(rm1["node_results"]["m4"]["outputs"]["main"][0]["file_name"], "custodian_d1.csv")
            self.assertEqual(len(_MockM365Handler.uploaded_payloads), 1)
            # Second poll of SharePoint folder sees 0 new files (stateful poll_state!)
            rm2 = asyncio.run(run_workflow(wf_m365, {}, store=st, execution_id="ex_sp_up", simulate=True))
            self.assertEqual(rm2["node_results"]["m3"]["outputs"]["main"][0]["count"], 0)
            self.assertTrue(rm2["node_results"]["m5"]["outputs"]["main"][0]["simulated"])
        finally:
            if mock_db.exists():
                mock_db.unlink()
            srv.shutdown()
            srv.server_close()
            server.store = orig_store
            server.job_queue = orig_queue
            td.cleanup()

    # --- Step 5: All 6 Ready-Made RisCura Workflow Templates Seeded & Strictly Valid ---
    def test_step5_all_six_riscura_templates_seeded_instantiate_and_validate(self) -> None:
        td, _db_path, st = self._with_temp_store()
        orig_store, orig_queue = server.store, server.job_queue
        server.store = st
        server.job_queue = JobQueue(lambda: server.store)
        try:
            expected_ids = [
                "tpl_riscura_month_end_pack",
                "tpl_riscura_manager_fees",
                "tpl_riscura_daily_custodian_recon",
                "tpl_riscura_capital_calls",
                "tpl_riscura_index_publication",
                "tpl_riscura_regulatory_watch",
            ]
            with local_test_client() as client:
                tpls = {t["id"]: t for t in client.get("/api/templates").json()["templates"]}
                for tid in expected_ids:
                    self.assertIn(tid, tpls)
                    inst = client.post(f"/api/templates/{tid}/instantiate", json={"values": {}, "save": True})
                    self.assertEqual(inst.status_code, 200, f"Failed to instantiate {tid}: {inst.text}")
                    wf = inst.json()["workflow"]
                    self.assertEqual(validate_workflow(wf, for_run=True, store=st), [])
        finally:
            server.store = orig_store
            server.job_queue = orig_queue
            td.cleanup()


if __name__ == "__main__":
    unittest.main()
