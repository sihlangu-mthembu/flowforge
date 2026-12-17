"""Security (S1-S5) and Phase 1 Engine (E1-E4) acceptance tests for FlowForge."""

from __future__ import annotations

import asyncio
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import server  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.nodes import safe_eval_arithmetic  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402


class TestSecurityS1ToS5(unittest.TestCase):
    def test_s1_host_and_origin_headers_enforced(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orig_store = server.store
            server.store = Store(Path(tmp) / "s1.db")
            seed_if_empty(server.store)
            try:
                client = TestClient(server.app)
                # Evil Host -> 403
                bad_host = client.get("/api/workflows", headers={"Host": "evil.com"})
                self.assertEqual(bad_host.status_code, 403)

                # Cross-site Origin on state-changing POST -> 403
                bad_origin = client.post(
                    "/api/secrets",
                    json={"key": "X", "value": "123456"},
                    headers={"Host": "localhost:8600", "Origin": "https://evil.com"},
                )
                self.assertEqual(bad_origin.status_code, 403)

                # Valid local studio Host + Origin -> 200
                ok = client.post(
                    "/api/secrets",
                    json={"key": "GOOD_KEY", "value": "my-secret-val"},
                    headers={"Host": "localhost:8600", "Origin": "http://localhost:8600"},
                )
                self.assertEqual(ok.status_code, 200)
            finally:
                server.store = orig_store

    def test_s2_safe_arithmetic_blocks_escape_and_computes_math(self) -> None:
        self.assertEqual(safe_eval_arithmetic("2*(3+4)"), 14)
        self.assertAlmostEqual(safe_eval_arithmetic("round(10 / 3, 2)"), 3.33)
        self.assertEqual(safe_eval_arithmetic("sum([1, 2, 3, 4])"), 10)
        self.assertEqual(safe_eval_arithmetic("max(4, abs(-9), min(2, 5))"), 9)

        for bad in [
            "().__class__",
            "().__class__.__mro__[1].__subclasses__()",
            "__import__('os').popen('whoami').read()",
            "2 ** 9999",
            "'hello'",
        ]:
            with self.assertRaises(ValueError, msg=f"Should have refused: {bad}"):
                safe_eval_arithmetic(bad)

    def test_s3_code_node_infinite_loop_times_out_without_freezing_event_loop(self) -> None:
        wf = {
            "id": "wf_inf",
            "name": "Infinite Loop Guard",
            "nodes": [
                {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                {"id": "n2", "type": "code_python", "name": "Hang", "config": {"code": "while True:\n    pass", "timeout_s": 0.5}},
            ],
            "edges": [{"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"}],
        }

        async def _run_with_heartbeat():
            ticks = 0

            async def heartbeat():
                nonlocal ticks
                for _ in range(5):
                    await asyncio.sleep(0.08)
                    ticks += 1

            t_hb = asyncio.create_task(heartbeat())
            rec = await run_workflow(wf, {})
            await t_hb
            return rec, ticks

        rec, ticks = asyncio.run(_run_with_heartbeat())
        self.assertEqual(rec["status"], "error")
        self.assertIn("timed out", rec["node_results"]["n2"]["error"].lower())
        # Event loop stayed completely responsive during child-process hang!
        self.assertEqual(ticks, 5)

    def test_s4_docker_compose_binds_localhost_only(self) -> None:
        compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertIn("127.0.0.1:8600:8600", compose)

    def test_s5_webhook_reply_no_leak_and_post_only_default_plus_secret_redaction(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "s5.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with TestClient(server.app) as client:
                    # GET on default POST-only webhook -> 405
                    r_get = client.get("/webhook/wf_webhook_triage")
                    self.assertEqual(r_get.status_code, 405)

                    # POST returns 202 with ONLY execution_id & status (no node_results!)
                    r_post = client.post("/webhook/wf_webhook_triage", json={"invoice_id": "INV-1", "amount": 500})
                    self.assertEqual(r_post.status_code, 202)
                    body = r_post.json()
                    self.assertEqual(set(body.keys()), {"execution_id", "status"})
                    self.assertNotIn("node_results", body)

                    # Secret redaction in stored executions
                    server.store.set_secret("MY_TOKEN", "super_secret_token_999")
                    server.store.save_workflow(
                        {
                            "id": "wf_sec_echo",
                            "name": "Secret Echo",
                            "nodes": [
                                {"id": "s1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                                {"id": "s2", "type": "set_fields", "name": "UseSecret", "config": {"fields": '{"hdr": "Bearer {{ $secret.MY_TOKEN }}"}'}},
                            ],
                            "edges": [{"id": "e1", "source": "s1", "sourceHandle": "main", "target": "s2"}],
                        }
                    )
                    run_r = client.post("/api/workflows/wf_sec_echo/run", json={})
                    self.assertEqual(run_r.status_code, 200)
                    saved_ex = run_r.json()
                    self.assertEqual(saved_ex["node_results"]["s2"]["outputs"]["main"][0]["hdr"], "Bearer ***")
                    conn = sqlite3.connect(db_path)
                    try:
                        raw_json = conn.execute("SELECT node_results_json FROM executions WHERE id = ?", (saved_ex["id"],)).fetchone()[0]
                    finally:
                        conn.close()
                    self.assertNotIn("super_secret_token_999", raw_json)
            finally:
                server.store = orig_store
                server.job_queue = orig_queue


class TestEngineE2E3E4(unittest.TestCase):
    def test_e2_per_node_scheduling_fast_branch_child_finishes_before_slow_branch(self) -> None:
        wf = {
            "id": "wf_e2",
            "name": "Per-Node Futures",
            "nodes": [
                {"id": "start", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"x": 1}'}},
                {"id": "slow", "type": "delay", "name": "Slow 0.7s", "config": {"seconds": 0.7}},
                {"id": "fast", "type": "delay", "name": "Fast 0.05s", "config": {"seconds": 0.05}},
                {"id": "fast_child", "type": "set_fields", "name": "Fast Child", "config": {"fields": '{"done": true}'}},
            ],
            "edges": [
                {"id": "e1", "source": "start", "sourceHandle": "main", "target": "slow"},
                {"id": "e2", "source": "start", "sourceHandle": "main", "target": "fast"},
                {"id": "e3", "source": "fast", "sourceHandle": "main", "target": "fast_child"},
            ],
        }
        rec = asyncio.run(run_workflow(wf, {}))
        self.assertEqual(rec["status"], "success")
        fast_child_done = rec["node_results"]["fast_child"]["finished_offset_ms"]
        slow_done = rec["node_results"]["slow"]["finished_offset_ms"]
        self.assertLess(fast_child_done, slow_done)

    def test_e2_node_settings_execute_once_continue_on_fail_always_output(self) -> None:
        wf = {
            "id": "wf_e2_opts",
            "name": "Node Settings",
            "nodes": [
                {"id": "t", "type": "manual_trigger", "name": "Start", "config": {"payload": '[{"v": 1}, {"v": 2}, {"v": 3}]'}},
                {"id": "once", "type": "set_fields", "name": "Once", "config": {"fields": '{"tag": "only_one"}'}, "settings": {"execute_once": True}},
                {"id": "flt", "type": "filter_items", "name": "EmptyFilter", "config": {"left": "{{ $json.v }}", "operator": "gt", "right": "999"}, "settings": {"always_output_data": True}},
                {"id": "boom", "type": "code_python", "name": "Boom", "config": {"code": "raise RuntimeError('soft fail')"}, "settings": {"continue_on_fail": True}},
                {"id": "after", "type": "set_fields", "name": "After", "config": {"fields": '{"saw_err": "{{ contains($json.error, \'soft fail\') }}"}'}},
            ],
            "edges": [
                {"id": "e1", "source": "t", "sourceHandle": "main", "target": "once"},
                {"id": "e2", "source": "once", "sourceHandle": "main", "target": "flt"},
                {"id": "e3", "source": "flt", "sourceHandle": "main", "target": "boom"},
                {"id": "e4", "source": "boom", "sourceHandle": "main", "target": "after"},
            ],
        }
        rec = asyncio.run(run_workflow(wf, {}))
        self.assertEqual(rec["status"], "success")
        self.assertEqual(rec["node_results"]["once"]["output_count"], 1)
        self.assertEqual(rec["node_results"]["flt"]["output_count"], 1)
        self.assertEqual(rec["node_results"]["boom"]["status"], "handled_error")
        self.assertTrue(rec["node_results"]["after"]["outputs"]["main"][0]["saw_err"])

    def test_e4_respond_to_webhook_and_e1_preview_endpoint(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(Path(tmp) / "e4.db")
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with TestClient(server.app) as client:
                    r = client.post(
                        "/webhook/wf_api_quote_calculator",
                        json={"client": "Acme", "subtotal": 20000, "vat_rate": 0.15, "due_days": 10},
                    )
                    self.assertEqual(r.status_code, 201)
                    self.assertEqual(r.headers.get("x-powered-by"), "FlowForge")
                    data = r.json()
                    self.assertTrue(data["ok"])
                    self.assertEqual(data["client"], "ACME")
                    self.assertEqual(data["tier"], "enterprise")
                    self.assertAlmostEqual(data["vat"], 3000.0)
                    self.assertAlmostEqual(data["total"], 23000.0)

                    # Live Inspector expression preview
                    p = client.post(
                        "/api/expressions/eval",
                        json={"template": "{{ $json.amount * 1.15 }}", "item": {"amount": 200}},
                    )
                    self.assertEqual(p.status_code, 200)
                    self.assertTrue(p.json()["ok"])
                    self.assertAlmostEqual(p.json()["result"], 230.0)
            finally:
                server.store = orig_store
                server.job_queue = orig_queue

    def test_e3_concurrency_limit_20_webhooks_stop_cancel_and_startup_interrupted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e3.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)

            # Pre-seed an orphaned 'running' execution to verify startup interrupted recovery
            server.store.enqueue_job("wf_old", "Old", "webhook", None, execution_id="ex_orphan")
            with server.store._conn() as conn:
                conn.execute("UPDATE executions SET status = 'running' WHERE id = 'ex_orphan'")
                conn.execute("UPDATE jobs SET status = 'running' WHERE execution_id = 'ex_orphan'")

            server.store.save_workflow(
                {
                    "id": "wf_conc",
                    "name": "Concurrency Capped",
                    "settings": {"max_concurrency": 2, "run_timeout_s": 30},
                    "nodes": [
                        {"id": "w1", "type": "webhook_trigger", "name": "Hook", "config": {"allowed_methods": "POST"}},
                        {"id": "w2", "type": "delay", "name": "Work", "config": {"seconds": 0.08}},
                    ],
                    "edges": [{"id": "e1", "source": "w1", "sourceHandle": "main", "target": "w2"}],
                }
            )
            server.store.save_workflow(
                {
                    "id": "wf_slow_cancel",
                    "name": "Slow Cancelable",
                    "nodes": [
                        {"id": "c1", "type": "webhook_trigger", "name": "Hook", "config": {"allowed_methods": "POST"}},
                        {"id": "c2", "type": "delay", "name": "Wait 10s", "config": {"seconds": 10}},
                    ],
                    "edges": [{"id": "e1", "source": "c1", "sourceHandle": "main", "target": "c2"}],
                }
            )
            try:
                with TestClient(server.app) as client:
                    # Verify startup marked orphaned run as interrupted
                    orphan = client.get("/api/executions/ex_orphan").json()
                    self.assertEqual(orphan["status"], "interrupted")

                    # Fire 20 webhooks with max_concurrency=2
                    ex_ids = []
                    for i in range(20):
                        resp = client.post("/webhook/wf_conc", json={"n": i})
                        self.assertEqual(resp.status_code, 202)
                        ex_ids.append(resp.json()["execution_id"])

                    # Wait for all 20 queued runs to finish
                    deadline = time.perf_counter() + 10.0
                    while time.perf_counter() < deadline:
                        statuses = [server.store.get_execution(eid)["status"] for eid in ex_ids]
                        if all(s == "success" for s in statuses):
                            break
                        time.sleep(0.05)

                    self.assertTrue(all(server.store.get_execution(eid)["status"] == "success" for eid in ex_ids))
                    self.assertLessEqual(server.job_queue.peak_per_workflow["wf_conc"], 2)

                    # Stop / Cancel within 1 second
                    r_slow = client.post("/webhook/wf_slow_cancel", json={})
                    self.assertEqual(r_slow.status_code, 202)
                    slow_id = r_slow.json()["execution_id"]
                    time.sleep(0.15)
                    t0 = time.perf_counter()
                    r_cancel = client.post(f"/api/executions/{slow_id}/cancel")
                    cancel_elapsed = time.perf_counter() - t0
                    self.assertEqual(r_cancel.status_code, 200)
                    self.assertLess(cancel_elapsed, 1.0)
                    self.assertEqual(client.get(f"/api/executions/{slow_id}").json()["status"], "cancelled")
            finally:
                server.store = orig_store
                server.job_queue = orig_queue


if __name__ == "__main__":
    unittest.main()
