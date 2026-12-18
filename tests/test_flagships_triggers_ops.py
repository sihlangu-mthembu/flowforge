"""Tests for Triggers (Form/Chat/SQL Poll), Data Validation Gate, Public Finance Data, Operations (Metrics/CSV/Backup), and all 5 Flagship Workflows."""

from __future__ import annotations

import asyncio
import http.server
import io
import json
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
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402
from flowforge.v2_nodes import WORKSPACE_DIR, validate_rows_against_schema  # noqa: E402
from tests.test_helpers import local_test_client  # noqa: E402


class _MockFinanceHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if "GetTimeseriesObservations" in self.path:
            body = json.dumps([{"Date": "2026-09-01", "Value": 18.42}]).encode("utf-8")
        elif "/country/" in self.path:
            body = json.dumps([{"page": 1}, [{"date": "2025", "value": 4.7, "countryiso3code": "ZAF"}]]).encode("utf-8")
        else:
            body = json.dumps({"observations": [{"date": "2026-09-01", "value": "4.15"}]}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return


class TestTriggersValidationOpsAndFlagships(unittest.TestCase):
    def _with_temp_store(self):
        td = tempfile.TemporaryDirectory()
        db_path = Path(td.name) / "flowforge.db"
        st = Store(db_path)
        seed_if_empty(st)
        return td, db_path, st

    def test_form_and_chat_triggers_ui_upload_and_host_origin_guard(self) -> None:
        td, _db_path, st = self._with_temp_store()
        orig_store, orig_queue = server.store, server.job_queue
        server.store = st
        server.job_queue = JobQueue(lambda: server.store)
        try:
            st.save_workflow(
                {
                    "id": "wf_test_form",
                    "name": "Hosted Intake Form",
                    "nodes": [
                        {
                            "id": "f1",
                            "type": "form_trigger",
                            "name": "Intake Form",
                            "config": {
                                "title": "Vendor Onboarding",
                                "fields": json.dumps(
                                    [
                                        {"name": "requester", "label": "Requester", "type": "text", "required": True},
                                        {"name": "attachment", "label": "Support Doc", "type": "file", "required": False},
                                    ]
                                ),
                            },
                        },
                        {
                            "id": "f2",
                            "type": "set_fields",
                            "name": "Acknowledge",
                            "config": {
                                "fields": '{"accepted": true, "who": "{{ $json.requester }}", "file": "{{ $json.binary.data.file_name }}"}',
                                "keep_existing": False,
                            },
                        },
                    ],
                    "edges": [{"id": "fe1", "source": "f1", "sourceHandle": "main", "target": "f2"}],
                }
            )
            st.save_workflow(
                {
                    "id": "wf_test_chat",
                    "name": "Hosted Policy Chat",
                    "nodes": [
                        {"id": "c1", "type": "chat_trigger", "name": "Chat UI", "config": {"title": "Policy Helper"}},
                        {
                            "id": "c2",
                            "type": "set_fields",
                            "name": "Reply",
                            "config": {"fields": '{"reply": "Echo: {{ $json.message }} ({{ $json.session_id }})"}', "keep_existing": False},
                        },
                    ],
                    "edges": [{"id": "ce1", "source": "c1", "sourceHandle": "main", "target": "c2"}],
                }
            )

            with local_test_client() as client:
                # Form GET + Multipart file upload POST
                r_page = client.get("/forms/wf_test_form")
                self.assertEqual(r_page.status_code, 200)
                self.assertIn("Vendor Onboarding", r_page.text)

                r_sub = client.post(
                    "/forms/wf_test_form",
                    data={"requester": "Sihla"},
                    files={"attachment": ("quote.txt", b"hello-attachment", "text/plain")},
                    headers={"Accept": "application/json"},
                )
                self.assertEqual(r_sub.status_code, 200)
                body = r_sub.json()
                self.assertEqual(body["status"], "success")
                self.assertTrue(body["result"]["accepted"])
                self.assertEqual(body["result"]["who"], "Sihla")
                self.assertEqual(body["result"]["file"], "quote.txt")

                # Cross-site Host & Origin guard on /forms/{wf_id}
                self.assertEqual(client.get("/forms/wf_test_form", headers={"Host": "evil.com"}).status_code, 403)
                self.assertEqual(
                    client.post(
                        "/forms/wf_test_form",
                        data={"requester": "Evil"},
                        headers={"Origin": "https://evil.com"},
                    ).status_code,
                    403,
                )

                # Chat GET + POST JSON + 415 non-JSON + Host/Origin guard
                r_chat_ui = client.get("/chat/wf_test_chat")
                self.assertEqual(r_chat_ui.status_code, 200)
                self.assertIn("Policy Helper", r_chat_ui.text)

                r_chat = client.post("/api/chat/wf_test_chat", json={"message": "Single issuer cap?", "session_id": "sess_9"})
                self.assertEqual(r_chat.status_code, 200)
                self.assertEqual(r_chat.json()["reply"], "Echo: Single issuer cap? (sess_9)")

                self.assertEqual(
                    client.post("/api/chat/wf_test_chat", content="hi", headers={"Content-Type": "text/plain"}).status_code,
                    415,
                )
                self.assertEqual(client.get("/chat/wf_test_chat", headers={"Host": "evil.com"}).status_code, 403)
                self.assertEqual(
                    client.post(
                        "/api/chat/wf_test_chat",
                        json={"message": "x"},
                        headers={"Origin": "https://evil.com"},
                    ).status_code,
                    403,
                )
        finally:
            server.store = orig_store
            server.job_queue = orig_queue
            td.cleanup()

    def test_sql_watermark_poller_only_emits_new_rows(self) -> None:
        td, _db_path, st = self._with_temp_store()
        WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
        ws_db_name = f"test_wm_{Path(td.name).name}.db"
        ws_db = WORKSPACE_DIR / ws_db_name
        try:
            conn = sqlite3.connect(ws_db)
            conn.execute("CREATE TABLE trade_events (id INTEGER PRIMARY KEY, fund TEXT, notional REAL)")
            conn.execute("INSERT INTO trade_events VALUES (1, 'Balanced', 100000), (2, 'Equity', 250000)")
            conn.commit()
            conn.close()

            wf = {
                "id": "wf_sql_poll",
                "name": "SQL Poll",
                "nodes": [
                    {
                        "id": "p1",
                        "type": "sql_poll_trigger",
                        "name": "Poll Trades",
                        "config": {
                            "connection_url": ws_db_name,
                            "table": "trade_events",
                            "watermark_column": "id",
                            "state_key": f"wm_{ws_db_name}",
                        },
                    }
                ],
                "edges": [],
            }

            r1 = asyncio.run(run_workflow(wf, {}, store=st))
            self.assertEqual(len(r1["node_results"]["p1"]["outputs"]["main"]), 2)

            r2 = asyncio.run(run_workflow(wf, {}, store=st))
            self.assertEqual(len(r2["node_results"]["p1"]["outputs"]["main"]), 0)

            conn = sqlite3.connect(ws_db)
            conn.execute("INSERT INTO trade_events VALUES (3, 'Income', 50000)")
            conn.commit()
            conn.close()

            r3 = asyncio.run(run_workflow(wf, {}, store=st))
            out3 = r3["node_results"]["p1"]["outputs"]["main"]
            self.assertEqual(len(out3), 1)
            self.assertEqual(out3[0]["id"], 3)
            self.assertEqual(out3[0]["fund"], "Income")
        finally:
            if ws_db.exists():
                ws_db.unlink()
            td.cleanup()

    def test_validate_data_gate_and_fail_safe_empty(self) -> None:
        wf = {
            "id": "wf_val_gate",
            "name": "Validation Gate",
            "nodes": [
                {"id": "t", "type": "manual_trigger", "name": "Rows", "config": {"payload": "[]"}},
                {
                    "id": "v",
                    "type": "validate_data",
                    "name": "Gate",
                    "config": {
                        "schema": json.dumps(
                            {
                                "code": {"type": "string", "required": True, "regex": r"^F-\d+$", "unique": True},
                                "return_pct": {"type": "number", "required": True, "min": -20, "max": 50},
                            }
                        ),
                        "fail_on_empty": True,
                    },
                },
            ],
            "edges": [{"id": "e1", "source": "t", "sourceHandle": "main", "target": "v"}],
        }
        # Mixed valid, out-of-range, bad regex, duplicate code
        payload = [
            {"code": "F-101", "return_pct": 4.2},
            {"code": "F-101", "return_pct": 3.1},  # duplicate
            {"code": "BAD", "return_pct": 120.0},  # regex + max
        ]
        rec = asyncio.run(run_workflow(wf, {}, trigger_payload=payload))
        self.assertEqual(len(rec["node_results"]["v"]["outputs"]["valid"]), 1)
        self.assertEqual(len(rec["node_results"]["v"]["outputs"]["invalid"]), 2)

        # Fail-safe on missing/empty record through DAG + direct empty dataset -> never valid
        rec_empty = asyncio.run(run_workflow(wf, {}, trigger_payload=[{}]))
        self.assertEqual(len(rec_empty["node_results"]["v"]["outputs"]["valid"]), 0)
        self.assertEqual(len(rec_empty["node_results"]["v"]["outputs"]["invalid"]), 1)

        v_empty, inv_empty = validate_rows_against_schema([], {"code": {"type": "string", "required": True}}, fail_on_empty=True)
        self.assertEqual(len(v_empty), 0)
        self.assertEqual(len(inv_empty), 1)

    def test_public_finance_data_sarb_and_world_bank_stamp_provenance(self) -> None:
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MockFinanceHandler)
        port = srv.server_address[1]
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            wf = {
                "id": "wf_pub_fin",
                "name": "Public Data",
                "nodes": [
                    {"id": "t", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                    {
                        "id": "sarb",
                        "type": "public_finance_data",
                        "name": "SARB FX",
                        "config": {"source": "sarb", "series": "USDZAR", "api_base_url": f"http://127.0.0.1:{port}"},
                    },
                    {
                        "id": "wb",
                        "type": "public_finance_data",
                        "name": "World Bank CPI",
                        "config": {"source": "world_bank", "series": "FP.CPI.TOTL.ZG", "country": "ZAF", "api_base_url": f"http://127.0.0.1:{port}"},
                    },
                ],
                "edges": [
                    {"id": "e1", "source": "t", "sourceHandle": "main", "target": "sarb"},
                    {"id": "e2", "source": "t", "sourceHandle": "main", "target": "wb"},
                ],
            }
            rec = asyncio.run(run_workflow(wf, {}))
            self.assertEqual(rec["status"], "success")
            sarb_row = rec["node_results"]["sarb"]["outputs"]["main"][0]
            self.assertEqual(sarb_row["data_source"], "SARB")
            self.assertEqual(sarb_row["series"], "USDZAR")
            self.assertEqual(sarb_row["Value"], 18.42)
            self.assertTrue(sarb_row["retrieved_at"])

            wb_row = rec["node_results"]["wb"]["outputs"]["main"][0]
            self.assertEqual(wb_row["data_source"], "WORLD_BANK")
            self.assertEqual(wb_row["value"], 4.7)
            self.assertTrue(wb_row["retrieved_at"])
        finally:
            srv.shutdown()
            srv.server_close()

    def test_operations_metrics_csv_guard_and_backup_restore_cli(self) -> None:
        td, db_path, st = self._with_temp_store()
        orig_store, orig_queue = server.store, server.job_queue
        server.store = st
        server.job_queue = JobQueue(lambda: server.store)
        try:
            st.set_secret("CUSTODIAN_KEY", "super-secret-value-123")
            with local_test_client() as client:
                # Run one flagship so metrics has real latency & impact data
                r_run = client.post("/api/workflows/wf_flagship_month_end_pack/run", json={})
                self.assertEqual(r_run.status_code, 200)

                r_m = client.get("/api/metrics")
                self.assertEqual(r_m.status_code, 200)
                m = r_m.json()
                self.assertGreaterEqual(m["totals"]["runs"], 1)
                self.assertGreaterEqual(m["totals"]["hours_saved"], 1.0)
                me_row = next(x for x in m["by_workflow"] if x["workflow_id"] == "wf_flagship_month_end_pack")
                self.assertIn("number-check", me_row["controls"])

                r_html = client.get("/metrics")
                self.assertEqual(r_html.status_code, 200)
                self.assertIn("Operations Metrics", r_html.text)

                r_csv = client.get("/api/metrics/opportunity-tracker.csv")
                self.assertEqual(r_csv.status_code, 200)
                self.assertIn("hours_before,hours_after,hours_saved", r_csv.text)
                self.assertIn("wf_flagship_month_end_pack", r_csv.text)

                # Host guard on metrics endpoints
                self.assertEqual(client.get("/metrics", headers={"Host": "evil.com"}).status_code, 403)
                self.assertEqual(client.get("/api/metrics", headers={"Host": "evil.com"}).status_code, 403)

            # Backup & Restore CLI roundtrip (default backup excludes .vault.key so secrets aren't in plaintext alongside key)
            bkp_zip = Path(td.name) / "snapshot.zip"
            self.assertEqual(cli.main(["--db", str(db_path), "backup", str(bkp_zip)]), 0)
            self.assertTrue(bkp_zip.exists())
            with zipfile.ZipFile(bkp_zip, "r") as zchk:
                self.assertNotIn(".vault.key", zchk.namelist())

            restored_dir = Path(td.name) / "restored_data"
            self.assertEqual(cli.main(["restore", str(bkp_zip), "--data-dir", str(restored_dir)]), 0)
            # Supplying the separately stored vault key decrypts secrets cleanly
            (restored_dir / ".vault.key").write_bytes(st.key_path.read_bytes())
            restored_store = Store(restored_dir / "flowforge.db")
            self.assertEqual(restored_store.get_secrets_map().get("CUSTODIAN_KEY"), "super-secret-value-123")
            self.assertIsNotNone(restored_store.get_workflow("wf_flagship_manager_fees"))

            # Corrupted backup must fail SHA-256 corruption check
            tampered_zip = Path(td.name) / "tampered.zip"
            with zipfile.ZipFile(bkp_zip, "r") as zin, zipfile.ZipFile(tampered_zip, "w") as zout:
                for info in zin.infolist():
                    data = zin.read(info)
                    if info.filename == "flowforge.db":
                        data = data + b"corrupt"
                    zout.writestr(info, data)
            with self.assertRaises(ValueError):
                cli.main(["restore", str(tampered_zip), "--data-dir", str(Path(td.name) / "bad_restore")])
        finally:
            server.store = orig_store
            server.job_queue = orig_queue
            td.cleanup()

    def test_all_five_flagship_workflows_golden_runs_offline(self) -> None:
        td, _db_path, st = self._with_temp_store()
        orig_store, orig_queue = server.store, server.job_queue
        server.store = st
        server.job_queue = JobQueue(lambda: server.store)
        try:
            with local_test_client() as client:
                # Flagship 1: Manager Fee Invoices (clean auto-post + evidence pack)
                r1 = client.post("/api/workflows/wf_flagship_manager_fees/run", json={})
                self.assertEqual(r1.status_code, 200)
                ex1 = r1.json()
                self.assertEqual(ex1["status"], "success")
                self.assertEqual(ex1["node_results"]["mf5"]["outputs"]["main"][0]["accounting_status"], "POSTED_TO_ACCOUNTING")

                # Evidence Pack downloadable & verified for Flagship 1
                ep1 = client.get(f"/api/executions/{ex1['id']}/evidence-pack")
                self.assertEqual(ep1.status_code, 200)
                with zipfile.ZipFile(io.BytesIO(ep1.content), "r") as zf:
                    names = set(zf.namelist())
                    self.assertIn("manifest.json", names)
                    self.assertIn("run_narrative.txt", names)
                    self.assertIn("audit_chain_verification.json", names)

                # Flagship 1 variance path -> pauses at four-eyes human approval, 2 distinct approvers + edit resume -> posted
                r1_var = client.post(
                    "/api/workflows/wf_flagship_manager_fees/run",
                    json={
                        "payload": {
                            "invoice_id": "INV-2026-099",
                            "vendor": "Alpha Asset Managers",
                            "text": "Invoice INV-2026-041 Q3 2026 | Management Fee: R100,000.00 | VAT (15%): R15,000.00 | Total: R115,000.00",
                            "nav": 100000000,  # expected fee R50k vs billed R100k -> blocked!
                            "mandate_bps": 60,
                            "started_by": "ops_analyst",
                        }
                    },
                )
                self.assertEqual(r1_var.status_code, 200)
                ex1_var = r1_var.json()
                self.assertEqual(ex1_var["status"], "waiting")
                rq1 = client.get("/api/review-queue?workflow_id=wf_flagship_manager_fees").json()
                self.assertEqual(rq1["count"], 1)
                tok1 = rq1["items"][0]["token"]
                # Initiator self-approval blocked (403)
                self.assertEqual(
                    client.post(
                        f"/approve/{ex1_var['id']}/{tok1}",
                        json={"decision": "approved", "approver": "ops_analyst"},
                    ).status_code,
                    403,
                )
                # 1st approver with edit-before-approve -> 202 awaiting second approver
                v1 = client.post(
                    f"/approve/{ex1_var['id']}/{tok1}",
                    json={"decision": "approved", "approver": "head_of_ops", "comment": "Verified rebate", "edits": {"billed_fee": 50000}},
                )
                self.assertEqual(v1.status_code, 202)
                self.assertEqual(v1.json()["approvals_received"], 1)
                # 2nd distinct approver completes four-eyes -> posts to accounting
                v2 = client.post(
                    f"/approve/{ex1_var['id']}/{tok1}",
                    json={"decision": "approved", "approver": "risk_officer", "comment": "Second sign-off"},
                )
                self.assertEqual(v2.status_code, 200)
                self.assertEqual(v2.json()["status"], "success")
                self.assertEqual(v2.json()["node_results"]["mf5"]["outputs"]["main"][0]["accounting_status"], "POSTED_TO_ACCOUNTING")

                # Flagship 2: Custodian Reconciliation (matched + break + ageing escalation)
                r2 = client.post("/api/workflows/wf_flagship_custodian_recon/run", json={})
                self.assertEqual(r2.status_code, 200)
                ex2 = r2.json()
                self.assertEqual(ex2["status"], "success")
                self.assertEqual(ex2["node_results"]["cr3"]["outputs"]["main"][0]["recon_route"], "RECON_CLEAN_MATCHED")
                self.assertEqual(ex2["node_results"]["cr4"]["outputs"]["main"][0]["recon_route"], "RECON_BREAK_LOGGED")

                # Flagship 3: Month-End Client Pack (valid -> reporting-kit -> number-check auto -> ready)
                r3 = client.post("/api/workflows/wf_flagship_month_end_pack/run", json={})
                self.assertEqual(r3.status_code, 200)
                ex3 = r3.json()
                self.assertEqual(ex3["status"], "success")
                self.assertEqual(ex3["node_results"]["me5"]["outputs"]["main"][0]["pack_status"], "CLIENT_PACK_VERIFIED_READY")

                # Flagship 3 with hallucinated commentary figure -> held for review
                r3_bad = client.post(
                    "/api/workflows/wf_flagship_month_end_pack/run",
                    json={
                        "payload": {
                            "fund": "Balanced Mandate",
                            "return_pct": 4.25,
                            "benchmark_pct": 3.8,
                            "commentary": "Balanced Mandate delivered 9.99% versus the 3.80% benchmark.",
                            "metrics": [{"fund": "Balanced Mandate", "return_pct": 4.25, "benchmark_pct": 3.8}],
                        }
                    },
                )
                self.assertEqual(r3_bad.status_code, 200)
                self.assertEqual(
                    r3_bad.json()["node_results"]["me6"]["outputs"]["main"][0]["pack_status"],
                    "CLIENT_PACK_HELD_FOR_REVIEW",
                )

                # Flagship 4: DDQ Response (ddq-reader -> edit-before-approve review -> approved draft emitted)
                r4 = client.post("/api/workflows/wf_flagship_ddq_response/run", json={})
                self.assertEqual(r4.status_code, 200)
                ex4 = r4.json()
                self.assertEqual(ex4["status"], "waiting")
                rq4 = client.get("/api/review-queue?workflow_id=wf_flagship_ddq_response").json()
                self.assertEqual(rq4["count"], 1)
                tok4 = rq4["items"][0]["token"]
                r4_res = client.post(
                    f"/approve/{ex4['id']}/{tok4}",
                    json={
                        "decision": "approved",
                        "approver": "senior_consultant",
                        "comment": "Updated T+1 wording",
                        "edits": {"draft_answer": "Single issuer capped at 10% NAV; 5% overnight T+1 cash buffer verified."},
                    },
                )
                self.assertEqual(r4_res.status_code, 200)
                self.assertEqual(r4_res.json()["status"], "success")
                out4 = r4_res.json()["node_results"]["dq5"]["outputs"]["main"][0]
                self.assertEqual(out4["ddq_status"], "DDQ_APPROVED_DRAFT_READY")
                self.assertIn("verified", out4["draft_answer"])

                # Flagship 5: Capital Call Notice (checked extraction -> pm_docs -> <10bd urgent treasury alert + evidence pack)
                r5 = client.post("/api/workflows/wf_flagship_capital_call/run", json={})
                self.assertEqual(r5.status_code, 200)
                ex5 = r5.json()
                self.assertEqual(ex5["status"], "success")
                self.assertEqual(ex5["node_results"]["cc6"]["outputs"]["main"][0]["treasury_route"], "TREASURY_URGENT_ALERT")
                self.assertEqual(client.get(f"/api/executions/{ex5['id']}/evidence-pack").status_code, 200)
        finally:
            server.store = orig_store
            server.job_queue = orig_queue
            td.cleanup()


if __name__ == "__main__":
    unittest.main()
