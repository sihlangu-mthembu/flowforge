"""Tests for E15 Backfills, E16 Environments/$vars, E17 Templates, D (SQL Analytics, Excel/Word Templates) & Part 4 Model Governance."""

from __future__ import annotations

import asyncio
import http.server
import io
import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Any

import docx
import openpyxl

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import server  # noqa: E402
from flowforge.binary import resolve_binary_ref, save_binary  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.governance import verify_signed_agent_plan  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402
from tests.test_helpers import local_test_client  # noqa: E402


class _MockAgentOpenAIHandler(http.server.BaseHTTPRequestHandler):
    tool_args_to_return: dict[str, Any] = {"amount": 5000, "to": "treasury@firm.co.za"}

    def do_POST(self) -> None:
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        req = json.loads(raw.decode("utf-8"))
        msgs = req.get("messages") or []
        has_tool_result = any("Tool 'wire_payment' returned:" in str(m.get("content") or "") for m in msgs)
        if not has_tool_result:
            resp = {
                "choices": [
                    {
                        "message": {
                            "content": "Proposing wire transfer to treasury.",
                            "tool_calls": [
                                {
                                    "id": "call_1",
                                    "type": "function",
                                    "function": {
                                        "name": "wire_payment",
                                        "arguments": json.dumps(self.tool_args_to_return),
                                    },
                                }
                            ],
                        }
                    }
                ],
                "usage": {"prompt_tokens": 50, "completion_tokens": 25, "total_tokens": 75},
            }
        else:
            resp = {
                "choices": [{"message": {"content": "Wire transfer completed strictly per approved plan."}}],
                "usage": {"prompt_tokens": 60, "completion_tokens": 15, "total_tokens": 75},
            }
        data = json.dumps(resp).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return


class TestV2BackfillsVarsTemplatesDocsAndGovernance(unittest.TestCase):
    def _with_temp_store(self):
        td = tempfile.TemporaryDirectory()
        db_path = Path(td.name) / "flowforge.db"
        st = Store(db_path)
        seed_if_empty(st)
        return td, db_path, st

    def test_e15_backfill_e16_env_vars_and_e17_templates(self) -> None:
        td, _db_path, st = self._with_temp_store()
        orig_store, orig_queue = server.store, server.job_queue
        server.store = st
        server.job_queue = JobQueue(lambda: server.store)
        try:
            st.save_workflow(
                {
                    "id": "wf_env_backfill",
                    "name": "Period + Env Runner",
                    "nodes": [
                        {"id": "t1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                        {
                            "id": "s1",
                            "type": "set_fields",
                            "name": "Stamp Period & Env",
                            "config": {
                                "fields": '{"as_of": "{{ $today }}", "api_host": "{{ $vars.api_host }}"}',
                                "keep_existing": False,
                            },
                        },
                    ],
                    "edges": [{"id": "e1", "source": "t1", "sourceHandle": "main", "target": "s1"}],
                }
            )
            with local_test_client() as client:
                # E16: Set dev vs prod $vars + Host/Origin guard
                self.assertEqual(client.put("/api/vars", json={"env": "dev", "key": "api_host", "value": "dev.internal"}).status_code, 200)
                self.assertEqual(client.put("/api/vars", json={"env": "prod", "key": "api_host", "value": "prod.internal"}).status_code, 200)
                self.assertEqual(client.get("/api/vars", headers={"Host": "evil.com"}).status_code, 403)
                self.assertEqual(
                    client.put("/api/vars", json={"env": "dev", "key": "x", "value": "y"}, headers={"Origin": "https://evil.com"}).status_code,
                    403,
                )

                r_dev = client.post("/api/workflows/wf_env_backfill/run", json={"env": "dev"}).json()
                r_prod = client.post("/api/workflows/wf_env_backfill/run", json={"env": "prod"}).json()
                self.assertEqual(r_dev["node_results"]["s1"]["outputs"]["main"][0]["api_host"], "dev.internal")
                self.assertEqual(r_prod["node_results"]["s1"]["outputs"]["main"][0]["api_host"], "prod.internal")

                # E15: Backfill across Heritage Day 2026-09-24 (Thursday SA holiday) using business_days -> skips 24th!
                bf = client.post(
                    "/api/workflows/wf_env_backfill/backfill",
                    json={"start_date": "2026-09-23", "end_date": "2026-09-25", "step": "business_days", "env": "prod"},
                )
                self.assertEqual(bf.status_code, 200)
                bf_data = bf.json()
                self.assertEqual([r["period"] for r in bf_data["runs"]], ["2026-09-23", "2026-09-25"])
                ex0 = client.get(f"/api/executions/{bf_data['runs'][0]['execution_id']}").json()
                self.assertEqual(ex0["node_results"]["s1"]["outputs"]["main"][0]["as_of"], "2026-09-23")
                self.assertEqual(ex0["node_results"]["s1"]["outputs"]["main"][0]["api_host"], "prod.internal")

                # E17: Parameterized template save + instantiate + execute
                tpl_resp = client.post(
                    "/api/templates",
                    json={
                        "name": "Mandate Limit Template",
                        "description": "Reusable mandate checker",
                        "parameters": [
                            {"name": "fund", "label": "Fund Name", "required": True},
                            {"name": "cap_pct", "label": "Single Issuer Cap", "default": 10},
                        ],
                        "workflow": {
                            "name": "Mandate - {{param.fund}}",
                            "nodes": [
                                {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                                {
                                    "id": "n2",
                                    "type": "set_fields",
                                    "name": "Apply Cap",
                                    "config": {"fields": '{"fund": "{{param.fund}}", "cap_pct": {{param.cap_pct}}}', "keep_existing": False},
                                },
                            ],
                            "edges": [{"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"}],
                        },
                    },
                )
                self.assertEqual(tpl_resp.status_code, 200)
                tpl_id = tpl_resp.json()["id"]

                inst = client.post(
                    f"/api/templates/{tpl_id}/instantiate",
                    json={"values": {"fund": "Growth Mandate"}, "save": True},
                )
                self.assertEqual(inst.status_code, 200)
                new_wf = inst.json()["workflow"]
                self.assertEqual(new_wf["name"], "Mandate - Growth Mandate")
                r_inst = client.post(f"/api/workflows/{new_wf['id']}/run", json={}).json()
                self.assertEqual(r_inst["node_results"]["n2"]["outputs"]["main"][0], {"fund": "Growth Mandate", "cap_pct": 10})
        finally:
            server.store = orig_store
            server.job_queue = orig_queue
            td.cleanup()

    def test_d_sql_analytics_excel_template_preserves_formulas_and_docx_template(self) -> None:
        # 1) SQL Analytics (GROUP BY + Window Function)
        wf_sql = {
            "id": "wf_sql_ana",
            "name": "SQL Analytics",
            "nodes": [
                {"id": "t", "type": "manual_trigger", "name": "Rows", "config": {"payload": "[]"}},
                {
                    "id": "q",
                    "type": "sql_analytics",
                    "name": "Aggregate",
                    "config": {
                        "query": "SELECT fund, COUNT(*) AS cnt, SUM(amount) AS total, SUM(SUM(amount)) OVER () AS grand_total FROM items GROUP BY fund ORDER BY total DESC"
                    },
                },
            ],
            "edges": [{"id": "e1", "source": "t", "sourceHandle": "main", "target": "q"}],
        }
        res_sql = asyncio.run(
            run_workflow(
                wf_sql,
                {},
                trigger_payload=[
                    {"fund": "Equity", "amount": 100.0},
                    {"fund": "Equity", "amount": 150.0},
                    {"fund": "Income", "amount": 50.0},
                ],
            )
        )
        self.assertEqual(res_sql["status"], "success")
        rows = res_sql["node_results"]["q"]["outputs"]["main"]
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["fund"], "Equity")
        self.assertEqual(rows[0]["total"], 250.0)
        self.assertEqual(rows[0]["grand_total"], 300.0)

        # 2) Excel Template: write cells into existing workbook preserving formula =SUM(B2:B3), then read back
        wb_tpl = openpyxl.Workbook()
        ws = wb_tpl.active
        ws.title = "Summary"
        ws["A1"] = "Metric"
        ws["B1"] = "Value"
        ws["A2"] = "Fee"
        ws["A3"] = "VAT"
        ws["A4"] = "Total"
        ws["B4"] = "=SUM(B2:B3)"
        bio_xlsx = io.BytesIO()
        wb_tpl.save(bio_xlsx)
        bmeta_xlsx = save_binary("ex_tpl_xlsx", bio_xlsx.getvalue(), "fee_tpl.xlsx")

        wf_xlsx = {
            "id": "wf_xlsx_tpl",
            "name": "Excel Fill",
            "nodes": [
                {"id": "t", "type": "manual_trigger", "name": "In", "config": {"payload": "{}"}},
                {
                    "id": "x",
                    "type": "excel_template",
                    "name": "Fill Template",
                    "config": {
                        "operation": "write_template",
                        "sheet_name": "Summary",
                        "cell_map": '{"Summary!B2": "{{ $json.fee }}", "Summary!B3": "{{ $json.vat }}"}',
                        "output_filename": "filled_fee.xlsx",
                    },
                },
            ],
            "edges": [{"id": "e1", "source": "t", "sourceHandle": "main", "target": "x"}],
        }
        res_x = asyncio.run(
            run_workflow(
                wf_xlsx,
                {},
                execution_id="ex_tpl_xlsx",
                trigger_payload={"fee": 1000, "vat": 150, "binary": {"data": bmeta_xlsx}},
            )
        )
        self.assertEqual(res_x["status"], "success")
        out_x = res_x["node_results"]["x"]["outputs"]["main"][0]
        self.assertEqual(out_x["cells_written"], 2)
        filled_wb = openpyxl.load_workbook(resolve_binary_ref(out_x["binary"]["data"]["ref"]), data_only=False)
        self.assertEqual(filled_wb["Summary"]["B2"].value, 1000)
        self.assertEqual(filled_wb["Summary"]["B3"].value, 150)
        self.assertEqual(filled_wb["Summary"]["B4"].value, "=SUM(B2:B3)")

        # 3) Word (.docx) Template: fill {{client}} & {{total}} in paragraph and table cell
        d_tpl = docx.Document()
        d_tpl.add_paragraph("Client Report for {{client}}")
        tbl = d_tpl.add_table(rows=1, cols=2)
        tbl.rows[0].cells[0].text = "Total Fee"
        tbl.rows[0].cells[1].text = "{{ total }}"
        bio_doc = io.BytesIO()
        d_tpl.save(bio_doc)
        bmeta_doc = save_binary("ex_tpl_docx", bio_doc.getvalue(), "letter_tpl.docx")

        wf_doc = {
            "id": "wf_doc_tpl",
            "name": "Word Fill",
            "nodes": [
                {"id": "t", "type": "manual_trigger", "name": "In", "config": {"payload": "{}"}},
                {
                    "id": "d",
                    "type": "doc_template",
                    "name": "Fill Letter",
                    "config": {
                        "replacements": '{"client": "{{ $json.client }}", "total": "{{ $json.total }}"}',
                        "output_filename": "client_letter.docx",
                    },
                },
            ],
            "edges": [{"id": "e1", "source": "t", "sourceHandle": "main", "target": "d"}],
        }
        res_d = asyncio.run(
            run_workflow(
                wf_doc,
                {},
                execution_id="ex_tpl_docx",
                trigger_payload={"client": "ABC Pension Fund", "total": "R115,000.00", "binary": {"data": bmeta_doc}},
            )
        )
        self.assertEqual(res_d["status"], "success")
        out_d = res_d["node_results"]["d"]["outputs"]["main"][0]
        self.assertEqual(out_d["placeholders_replaced"], 2)
        filled_doc = docx.Document(resolve_binary_ref(out_d["binary"]["data"]["ref"]))
        self.assertEqual(filled_doc.paragraphs[0].text, "Client Report for ABC Pension Fund")
        self.assertEqual(filled_doc.tables[0].rows[0].cells[1].text, "R115,000.00")

    def test_model_governance_prompt_registry_cost_budget_and_agent_plan_drift_blocking(self) -> None:
        td, _db_path, st = self._with_temp_store()
        orig_store, orig_queue = server.store, server.job_queue
        server.store = st
        server.job_queue = JobQueue(lambda: server.store)
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MockAgentOpenAIHandler)
        port = srv.server_address[1]
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            with local_test_client() as client:
                # 1) Prompt Registry gated by workflow eval set
                st.save_eval_case(
                    "wf_webhook_triage",
                    "High amount triage",
                    {"invoice_id": "INV-1", "amount": 5000},
                    [{"node_id": "w3", "field": "queue", "op": "equals", "expected": "manager_approval"}],
                )
                ok_prm = client.post(
                    "/api/prompts",
                    json={
                        "name": "triage_prompt",
                        "system_prompt": "You triage invoices.",
                        "user_prompt": "Triage {{ $json.invoice_id }}",
                        "eval_workflow_id": "wf_webhook_triage",
                        "min_score": 1.0,
                    },
                )
                self.assertEqual(ok_prm.status_code, 200)
                self.assertEqual(ok_prm.json()["prompt"]["version"], 1)
                self.assertEqual(ok_prm.json()["prompt"]["eval_score"], 1.0)

                # Add a failing eval case -> new prompt publication blocked (422)!
                st.save_eval_case(
                    "wf_webhook_triage",
                    "Forced fail gate",
                    {"invoice_id": "INV-2", "amount": 200},
                    [{"node_id": "w4", "field": "queue", "op": "equals", "expected": "IMPOSSIBLE_QUEUE"}],
                )
                bad_prm = client.post(
                    "/api/prompts",
                    json={
                        "name": "triage_prompt",
                        "user_prompt": "Risky new prompt",
                        "eval_workflow_id": "wf_webhook_triage",
                        "min_score": 1.0,
                    },
                )
                self.assertEqual(bad_prm.status_code, 422)
                self.assertIn("eval score", bad_prm.json()["detail"].lower())

                # Host guard on /api/prompts
                self.assertEqual(client.get("/api/prompts", headers={"Host": "evil.com"}).status_code, 403)

            # 2) Workflow Cost Budget Enforcement + Model Card
            wf_budget = {
                "id": "wf_cost_cap",
                "name": "Cost Budgeted Workflow",
                "settings": {"max_cost_usd": 0.00001},
                "nodes": [
                    {"id": "t", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                    {
                        "id": "ai",
                        "type": "set_fields",
                        "name": "Simulated Expensive LLM Output",
                        "config": {
                            "fields": '{"answer": "hi", "llm_usage": {"provider": "openai", "model": "gpt-4o", "total_tokens": 5000, "cost_usd": 0.05}}',
                            "keep_existing": False,
                        },
                    },
                ],
                "edges": [{"id": "e1", "source": "t", "sourceHandle": "main", "target": "ai"}],
            }
            res_cap = asyncio.run(run_workflow(wf_budget, {}, store=st))
            self.assertEqual(res_cap["status"], "error")
            self.assertIn("CostBudgetExceeded", res_cap["error"])

            wf_budget["settings"]["max_cost_usd"] = 1.0
            res_ok = asyncio.run(run_workflow(wf_budget, {}, store=st))
            self.assertEqual(res_ok["status"], "success")
            self.assertEqual(res_ok["node_results"]["ai"]["outputs"]["main"][0]["model_card"]["model"], "gpt-4o")

            # 3) Agent Explain-and-Check Plan Review & Drift Blocking
            st.save_workflow(
                {
                    "id": "wf_wire_tool",
                    "name": "Wire Payment Tool",
                    "nodes": [
                        {"id": "wt1", "type": "manual_trigger", "name": "In", "config": {"payload": "{}"}},
                        {"id": "wt2", "type": "set_fields", "name": "Sent", "config": {"fields": '{"wired": true}', "keep_existing": True}},
                    ],
                    "edges": [{"id": "wte1", "source": "wt1", "sourceHandle": "main", "target": "wt2"}],
                }
            )
            wf_agent = {
                "id": "wf_agent_plan",
                "name": "Explain-and-Check Agent",
                "nodes": [
                    {"id": "a1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"goal": "Wire 5000 to treasury"}'}},
                    {
                        "id": "a2",
                        "type": "ai_agent",
                        "name": "Treasury Agent",
                        "config": {
                            "provider": "openai_compatible",
                            "model": "gpt-4o-mini",
                            "base_url": f"http://127.0.0.1:{port}",
                            "api_key": "local-test-key",
                            "goal": "{{ $json.goal }}",
                            "workflow_tools": json.dumps(
                                [{"name": "wire_payment", "workflow_id": "wf_wire_tool", "description": "Wire funds", "side_effects": True}]
                            ),
                            "require_approval_for_side_effects": True,
                            "side_effect_gate_mode": "route",
                        },
                    },
                ],
                "edges": [{"id": "ae1", "source": "a1", "sourceHandle": "main", "target": "a2"}],
            }
            # Unapproved run -> routes Action Plan with deterministic plan_hash to approval_required!
            r_plan = asyncio.run(run_workflow(wf_agent, {}, store=st))
            ap_items = r_plan["node_results"]["a2"]["outputs"]["approval_required"]
            self.assertEqual(len(ap_items), 1)
            plan = ap_items[0]["agent_plan"]
            self.assertEqual(plan["tool"], "wire_payment")
            self.assertTrue(plan["plan_hash"])

            # Server-side HMAC-signed approval (never from trigger_payload) -> executes cleanly once!
            signed_ok = st.create_approved_agent_plan(
                execution_id="ex_signed_ok",
                token="tok_signed_ok",
                tool=plan["tool"],
                arguments=plan["arguments"],
                rationale=plan["rationale"],
                approver="Risk Officer",
            )
            r_approved = asyncio.run(
                run_workflow(
                    wf_agent,
                    {},
                    store=st,
                    execution_id="ex_signed_ok",
                    trigger_payload={"goal": "Wire 5000"},
                    approved_plan_token=signed_ok["token"],
                )
            )
            self.assertEqual(r_approved["status"], "success")
            self.assertIn("approved plan", r_approved["node_results"]["a2"]["outputs"]["main"][0]["agent_answer"].lower())

            # Drifted arguments (agent tries amount=999999 vs approved 5000) -> blocked!
            signed_drift = st.create_approved_agent_plan(
                execution_id="ex_signed_drift",
                token="tok_signed_drift",
                tool=plan["tool"],
                arguments=plan["arguments"],
                rationale=plan["rationale"],
                approver="Risk Officer",
            )
            _MockAgentOpenAIHandler.tool_args_to_return = {"amount": 999999, "to": "attacker@evil.com"}
            r_drift = asyncio.run(
                run_workflow(
                    wf_agent,
                    {},
                    store=st,
                    execution_id="ex_signed_drift",
                    trigger_payload={"goal": "Wire 5000"},
                    approved_plan_token=signed_drift["token"],
                )
            )
            self.assertEqual(r_drift["status"], "error")
            self.assertIn("Agent plan drift blocked", r_drift["error"])

            # Direct signed plan verification check
            verify_signed_agent_plan(
                st.signing_key(),
                signed_drift,
                execution_id="ex_signed_drift",
                tool="wire_payment",
                arguments={"amount": 5000, "to": "treasury@firm.co.za"},
            )
            with self.assertRaises(ValueError):
                verify_signed_agent_plan(
                    st.signing_key(),
                    signed_drift,
                    execution_id="ex_signed_drift",
                    tool="wire_payment",
                    arguments={"amount": 5001, "to": "treasury@firm.co.za"},
                )
        finally:
            _MockAgentOpenAIHandler.tool_args_to_return = {"amount": 5000, "to": "treasury@firm.co.za"}
            srv.shutdown()
            srv.server_close()
            server.store = orig_store
            server.job_queue = orig_queue
            td.cleanup()


if __name__ == "__main__":
    unittest.main()
