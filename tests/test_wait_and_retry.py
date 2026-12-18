"""E5 (Wait & Resume + Human Approval across restarts) and E6 (Retry from failed node + Error Workflow) tests."""

from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path

from tests.test_helpers import local_test_client

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import server  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402


class TestWaitResumeAndRetryE5E6(unittest.TestCase):
    def test_e5_human_approval_survives_restart_approved_and_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e5_approval.db"
            orig_store = server.store
            orig_queue = server.job_queue
            try:
                # Server instance #1: start seeded Four-Eyes Payment Approval workflow
                server.store = Store(db_path)
                server.job_queue = JobQueue(lambda: server.store)
                seed_if_empty(server.store)
                with local_test_client() as client1:
                    r1 = client1.post("/api/workflows/wf_payment_approval/run", json={})
                    self.assertEqual(r1.status_code, 200)
                    ex1 = r1.json()
                    self.assertEqual(ex1["status"], "waiting")
                    self.assertEqual(ex1["node_results"]["ap2"]["status"], "waiting")
                    token1 = ex1["node_results"]["ap2"]["wait"]["token"]
                    ex1_id = ex1["id"]

                # Simulate FULL SERVER RESTART: brand-new Store & JobQueue (runs mark_interrupted_on_startup)
                server.store = Store(db_path)
                server.job_queue = JobQueue(lambda: server.store)
                with local_test_client() as client2:
                    # Waiting run MUST survive restart (NOT marked interrupted!)
                    still_waiting = client2.get(f"/api/executions/{ex1_id}").json()
                    self.assertEqual(still_waiting["status"], "waiting")

                    # Local approval HTML page loads cleanly
                    page = client2.get(f"/approve/{ex1_id}/{token1}")
                    self.assertEqual(page.status_code, 200)
                    self.assertIn("Approve Payment PAY-2026-412", page.text)

                    # Post approval decision with comment -> completes exact same execution
                    resumed = client2.post(
                        f"/resume/{ex1_id}/{token1}",
                        json={"decision": "approved", "approver": "Sihla CFO", "comment": "PO #412 verified"},
                    )
                    self.assertEqual(resumed.status_code, 200)
                    done = resumed.json()
                    self.assertEqual(done["id"], ex1_id)
                    self.assertEqual(done["status"], "success")
                    self.assertTrue(done["node_results"]["ap1"].get("reused"))
                    self.assertEqual(done["node_results"]["ap3"]["status"], "success")
                    self.assertEqual(done["node_results"]["ap4"]["status"], "skipped")
                    out = done["node_results"]["ap3"]["outputs"]["main"][0]
                    self.assertEqual(out["payment_status"], "RELEASED")
                    self.assertEqual(out["released_by"], "Sihla CFO")
                    self.assertEqual(out["note"], "PO #412 verified")

                    # One-time token cannot be replayed
                    replay = client2.post(f"/resume/{ex1_id}/{token1}", json={"decision": "rejected"})
                    self.assertEqual(replay.status_code, 404)

                    # Test rejection branch too
                    r2 = client2.post("/api/workflows/wf_payment_approval/run", json={}).json()
                    token2 = r2["node_results"]["ap2"]["wait"]["token"]
                    rej = client2.post(
                        f"/resume/{r2['id']}/{token2}",
                        json={"decision": "rejected", "approver": "Risk Officer", "comment": "Duplicate invoice"},
                    ).json()
                    self.assertEqual(rej["status"], "success")
                    self.assertEqual(rej["node_results"]["ap3"]["status"], "skipped")
                    self.assertEqual(rej["node_results"]["ap4"]["status"], "success")
                    self.assertEqual(rej["node_results"]["ap4"]["outputs"]["main"][0]["reason"], "Duplicate invoice")
            finally:
                server.store = orig_store
                server.job_queue = orig_queue

    def test_e5_wait_duration_auto_resumes_and_form_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e5_wait.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            try:
                server.store.save_workflow(
                    {
                        "id": "wf_wait_dur",
                        "name": "Wait Duration",
                        "nodes": [
                            {"id": "d1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"job": "A"}'}},
                            {"id": "d2", "type": "wait_resume", "name": "Wait 0.2s", "config": {"mode": "duration", "seconds": 0.2}},
                            {"id": "d3", "type": "set_fields", "name": "After", "config": {"fields": '{"finished": true}'}},
                        ],
                        "edges": [
                            {"id": "e1", "source": "d1", "sourceHandle": "main", "target": "d2"},
                            {"id": "e2", "source": "d2", "sourceHandle": "main", "target": "d3"},
                        ],
                    }
                )
                server.store.save_workflow(
                    {
                        "id": "wf_wait_form",
                        "name": "Wait Form",
                        "nodes": [
                            {"id": "f1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"ticket": "T-9"}'}},
                            {"id": "f2", "type": "wait_resume", "name": "Ask User", "config": {"mode": "form", "title": "Need Reference", "form_fields": "ref_code,notes"}},
                            {"id": "f3", "type": "set_fields", "name": "Finish", "config": {"fields": '{"got_ref": "{{ $json.ref_code }}"}'}},
                        ],
                        "edges": [
                            {"id": "fe1", "source": "f1", "sourceHandle": "main", "target": "f2"},
                            {"id": "fe2", "source": "f2", "sourceHandle": "main", "target": "f3"},
                        ],
                    }
                )
                with local_test_client() as client:
                    # Duration wait auto-resumes via scheduler loop
                    ex = client.post("/api/workflows/wf_wait_dur/run", json={}).json()
                    self.assertEqual(ex["status"], "waiting")
                    deadline = time.perf_counter() + 4.0
                    latest = ex
                    while time.perf_counter() < deadline:
                        latest = client.get(f"/api/executions/{ex['id']}").json()
                        if latest["status"] == "success":
                            break
                        time.sleep(0.15)
                    self.assertEqual(latest["status"], "success")
                    self.assertTrue(latest["node_results"]["d3"]["outputs"]["main"][0]["finished"])

                    # Form wait: GET renders form HTML, POST form-urlencoded resumes
                    fex = client.post("/api/workflows/wf_wait_form/run", json={}).json()
                    ftok = fex["node_results"]["f2"]["wait"]["token"]
                    fpage = client.get(f"/resume/{fex['id']}/{ftok}")
                    self.assertEqual(fpage.status_code, 200)
                    self.assertIn("ref_code", fpage.text)
                    fsub = client.post(
                        f"/resume/{fex['id']}/{ftok}",
                        content="ref_code=PO-889&notes=Looks+good",
                        headers={"Content-Type": "application/x-www-form-urlencoded"},
                    )
                    self.assertEqual(fsub.status_code, 200)
                    self.assertIn("Workflow Resumed", fsub.text)
                    f_done = client.get(f"/api/executions/{fex['id']}").json()
                    self.assertEqual(f_done["status"], "success")
                    self.assertEqual(f_done["node_results"]["f3"]["outputs"]["main"][0]["got_ref"], "PO-889")
            finally:
                server.store = orig_store
                server.job_queue = orig_queue

    def test_e6_retry_from_failed_node_runs_only_nodes_3_to_5_and_error_workflow_fires(self) -> None:
        counter_file = "_e6_retry_counter.log"
        counter_path = ROOT / "data" / "workspace" / counter_file
        alert_log_path = ROOT / "data" / "workspace" / "error_alerts.log"
        if counter_path.exists():
            counter_path.unlink()
        if alert_log_path.exists():
            alert_log_path.unlink()

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e6_retry.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                wf_5 = {
                    "id": "wf_five_steps",
                    "name": "5-Step Pipeline",
                    "settings": {"error_workflow_id": "wf_error_notifier"},
                    "nodes": [
                        {"id": "n1", "type": "manual_trigger", "name": "Step 1 Trigger", "config": {"payload": '{"val": 10}'}},
                        {"id": "n2", "type": "file_io", "name": "Step 2 SideEffect", "config": {"operation": "append_line", "filename": counter_file, "content": "RAN_STEP_2"}},
                        {"id": "n3", "type": "code_python", "name": "Step 3 Broken", "config": {"code": "raise ValueError('bug in step 3')"}},
                        {"id": "n4", "type": "set_fields", "name": "Step 4 Enrich", "config": {"fields": '{"enriched": "{{ $json.val * 3 }}"}'}},
                        {"id": "n5", "type": "set_fields", "name": "Step 5 Final", "config": {"fields": '{"done": true}'}},
                    ],
                    "edges": [
                        {"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"},
                        {"id": "e2", "source": "n2", "sourceHandle": "main", "target": "n3"},
                        {"id": "e3", "source": "n3", "sourceHandle": "main", "target": "n4"},
                        {"id": "e4", "source": "n4", "sourceHandle": "main", "target": "n5"},
                    ],
                }
                server.store.save_workflow(wf_5)

                with local_test_client() as client:
                    # Run 1: fails at Step 3 -> Error Workflow auto-triggers & writes alert log!
                    fail_ex = client.post("/api/workflows/wf_five_steps/run", json={}).json()
                    self.assertEqual(fail_ex["status"], "error")
                    self.assertEqual(fail_ex["node_results"]["n3"]["status"], "error")
                    self.assertEqual(fail_ex["node_results"]["n4"]["status"], "skipped")
                    self.assertEqual(len(counter_path.read_text(encoding="utf-8").strip().splitlines()), 1)

                    # Verify E6 Error Workflow fired automatically
                    err_runs = client.get("/api/executions?workflow_id=wf_error_notifier").json()["executions"]
                    self.assertGreaterEqual(len(err_runs), 1)
                    self.assertEqual(err_runs[0]["trigger_type"], "error_workflow")
                    self.assertEqual(err_runs[0]["status"], "success")
                    self.assertTrue(alert_log_path.exists())
                    self.assertIn("5-Step Pipeline", alert_log_path.read_text(encoding="utf-8"))

                    # Now FIX node 3 in the workflow
                    wf_5["nodes"][2]["config"]["code"] = "result = {'val': 25}"
                    server.store.save_workflow(wf_5)

                    # E6: Retry from failed node (auto-detects n3) -> ONLY n3, n4, n5 execute!
                    retried = client.post(f"/api/executions/{fail_ex['id']}/retry", json={}).json()
                    self.assertEqual(retried["status"], "success")
                    self.assertTrue(retried["node_results"]["n1"].get("reused"))
                    self.assertTrue(retried["node_results"]["n2"].get("reused"))
                    self.assertFalse(retried["node_results"]["n3"].get("reused", False))
                    self.assertFalse(retried["node_results"]["n4"].get("reused", False))
                    self.assertFalse(retried["node_results"]["n5"].get("reused", False))
                    self.assertEqual(retried["node_results"]["n5"]["outputs"]["main"][0]["enriched"], 75)
                    self.assertTrue(retried["node_results"]["n5"]["outputs"]["main"][0]["done"])

                    # Physical proof: Step 2's file append STILL happened only ONCE!
                    self.assertEqual(len(counter_path.read_text(encoding="utf-8").strip().splitlines()), 1)
            finally:
                server.store = orig_store
                server.job_queue = orig_queue
                if counter_path.exists():
                    counter_path.unlink()
                if alert_log_path.exists():
                    alert_log_path.unlink()


if __name__ == "__main__":
    unittest.main()
