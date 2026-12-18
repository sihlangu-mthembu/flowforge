"""Unit, integration, and API tests for FlowForge v1.0."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import sqlite3
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

from tests.test_helpers import local_test_client

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import cli  # noqa: E402
import server  # noqa: E402
from flowforge.engine import run_single_node, run_workflow  # noqa: E402
from flowforge.expressions import resolve_value  # noqa: E402
from flowforge.importer import import_n8n_workflow  # noqa: E402
from flowforge.nodes import _apply_credential_headers  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402


class TestExpressions(unittest.TestCase):
    def test_json_node_secret_and_interpolation(self) -> None:
        item = {"user": {"name": "Sihla"}, "items": [{"price": 250}]}
        nodes = {"Fetch": [{"rate": 18.5}]}
        secrets = {"API_KEY": "sk-test-123"}

        self.assertEqual(resolve_value("{{ $json.items[0].price }}", item, nodes, secrets), 250)
        self.assertEqual(resolve_value("Hello {{ $json.user.name }}!", item, nodes, secrets), "Hello Sihla!")
        self.assertEqual(resolve_value('{{ $node["Fetch"].json.rate }}', item, nodes, secrets), 18.5)
        self.assertEqual(resolve_value("{{ $secret.API_KEY }}", item, nodes, secrets), "sk-test-123")


class TestParallelEngineErrorPortsAndPinning(unittest.TestCase):
    def test_parallel_wave_execution_runs_branches_concurrently(self) -> None:
        wf = {
            "id": "wf_par",
            "name": "Parallel Waves",
            "nodes": [
                {"id": "t", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                {"id": "d1", "type": "delay", "name": "Wait A", "config": {"seconds": 0.2}},
                {"id": "d2", "type": "delay", "name": "Wait B", "config": {"seconds": 0.2}},
                {"id": "d3", "type": "delay", "name": "Wait C", "config": {"seconds": 0.2}},
            ],
            "edges": [
                {"id": "e1", "source": "t", "sourceHandle": "main", "target": "d1"},
                {"id": "e2", "source": "t", "sourceHandle": "main", "target": "d2"},
                {"id": "e3", "source": "t", "sourceHandle": "main", "target": "d3"},
            ],
        }
        t0 = time.perf_counter()
        rec = asyncio.run(run_workflow(wf, {}))
        elapsed = time.perf_counter() - t0
        self.assertEqual(rec["status"], "success")
        # 3 x 0.2s branches in parallel should finish well under 0.55s (sequential would be >=0.6s)
        self.assertLess(elapsed, 0.55)

    def test_error_output_port_catches_failure_and_routes_fallback(self) -> None:
        wf = {
            "id": "wf_err_port",
            "name": "Error Port",
            "nodes": [
                {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"order_id": "ORD-77"}'}},
                {"id": "n2", "type": "code_python", "name": "Flaky ERP", "config": {"code": "raise RuntimeError('ERP 503')"}},
                {"id": "n3", "type": "set_fields", "name": "Happy Path", "config": {"fields": '{"ok": true}'}},
                {"id": "n4", "type": "set_fields", "name": "Error Handler", "config": {"fields": '{"recovered": true, "reason": "{{ $json.error }}", "order": "{{ $json.input.order_id }}"}', "keep_existing": False}},
            ],
            "edges": [
                {"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"},
                {"id": "e2", "source": "n2", "sourceHandle": "main", "target": "n3"},
                {"id": "e3", "source": "n2", "sourceHandle": "error", "target": "n4"},
            ],
        }
        rec = asyncio.run(run_workflow(wf, {}))
        self.assertEqual(rec["status"], "success")
        self.assertEqual(rec["node_results"]["n2"]["status"], "handled_error")
        self.assertEqual(rec["node_results"]["n3"]["status"], "skipped")
        self.assertEqual(rec["node_results"]["n4"]["status"], "success")
        out = rec["node_results"]["n4"]["outputs"]["main"][0]
        self.assertTrue(out["recovered"])
        self.assertEqual(out["order"], "ORD-77")
        self.assertIn("ERP 503", out["reason"])

    def test_pinned_output_short_circuits_execution(self) -> None:
        wf = {
            "id": "wf_pin",
            "name": "Pinned Node",
            "nodes": [
                {"id": "p1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                {
                    "id": "p2",
                    "type": "code_python",
                    "name": "Would Crash If Run",
                    "config": {"code": "raise RuntimeError('Should never execute when pinned!')"},
                    "pinned_output": {"main": [{"rate": 18.75, "source": "pinned_mock"}]},
                },
                {"id": "p3", "type": "set_fields", "name": "Read Pin", "config": {"fields": '{"zar": "{{ $json.rate }}"}', "keep_existing": False}},
            ],
            "edges": [
                {"id": "e1", "source": "p1", "sourceHandle": "main", "target": "p2"},
                {"id": "e2", "source": "p2", "sourceHandle": "main", "target": "p3"},
            ],
        }
        rec = asyncio.run(run_workflow(wf, {}))
        self.assertEqual(rec["status"], "success")
        self.assertEqual(rec["node_results"]["p2"]["status"], "pinned")
        self.assertEqual(rec["node_results"]["p3"]["outputs"]["main"][0]["zar"], 18.75)

    def test_single_node_execution(self) -> None:
        wf = {
            "id": "wf_one",
            "name": "Single Node",
            "nodes": [
                {"id": "c1", "type": "code_python", "name": "Square", "config": {"code": "result = {'sq': item['n'] ** 2}"}},
            ],
            "edges": [],
        }
        res = asyncio.run(run_single_node(wf, "c1", {}, input_items=[{"n": 9}]))
        self.assertEqual(res["status"], "success")
        self.assertEqual(res["outputs"]["main"][0]["sq"], 81)

    def test_split_filter_merge_loop_csv_and_sqlite(self) -> None:
        db_name = "_unit_test_orders.db"
        wf = {
            "id": "wf_sql",
            "name": "Split, CSV, Loop & SQLite",
            "nodes": [
                {
                    "id": "s1",
                    "type": "manual_trigger",
                    "name": "Batch",
                    "config": {
                        "payload": '{"csv": "id,total\\nA1,900\\nA1,900\\nB2,120\\nC3,750"}'
                    },
                },
                {"id": "s2", "type": "plugin_csv", "name": "Parse CSV", "config": {"mode": "parse", "csv_field": "{{ $json.csv }}"}},
                {"id": "s3", "type": "merge_items", "name": "Dedupe", "config": {"mode": "dedupe_by_key", "dedupe_key": "id"}},
                {"id": "s4", "type": "filter_items", "name": "High", "config": {"left": "{{ $json.total }}", "operator": "gt", "right": "500"}},
                {"id": "s5", "type": "loop_paginate", "name": "Chunk", "config": {"mode": "chunk_batches", "batch_size": 1, "max_pages": 5}},
                {
                    "id": "s6",
                    "type": "sql_query",
                    "name": "Insert",
                    "config": {
                        "db_file": db_name,
                        "setup_sql": "DROP TABLE IF EXISTS t; CREATE TABLE t (id TEXT, total REAL);",
                        "query": "INSERT INTO t (id, total) VALUES (?, ?)",
                        "params": '["{{ $json.id }}", "{{ $json.total }}"]',
                    },
                },
                {
                    "id": "s7",
                    "type": "sql_query",
                    "name": "ReadBack",
                    "config": {"db_file": db_name, "setup_sql": "", "query": "SELECT id, total FROM t ORDER BY id", "params": "[]"},
                },
            ],
            "edges": [
                {"id": "e1", "source": "s1", "sourceHandle": "main", "target": "s2"},
                {"id": "e2", "source": "s2", "sourceHandle": "main", "target": "s3"},
                {"id": "e3", "source": "s3", "sourceHandle": "main", "target": "s4"},
                {"id": "e4", "source": "s4", "sourceHandle": "main", "target": "s5"},
                {"id": "e5", "source": "s4", "sourceHandle": "main", "target": "s6"},
                {"id": "e6", "source": "s6", "sourceHandle": "main", "target": "s7"},
            ],
        }
        rec = asyncio.run(run_workflow(wf, {}))
        self.assertEqual(rec["status"], "success")
        self.assertEqual(rec["node_results"]["s2"]["output_count"], 4)
        self.assertEqual(rec["node_results"]["s3"]["output_count"], 3)
        self.assertEqual(rec["node_results"]["s4"]["output_count"], 2)
        self.assertEqual(rec["node_results"]["s5"]["output_count"], 2)
        self.assertEqual(
            rec["node_results"]["s7"]["outputs"]["main"],
            [{"id": "A1", "total": 900.0}, {"id": "C3", "total": 750.0}],
        )
        test_db = ROOT / "data" / "workspace" / db_name
        if test_db.exists():
            test_db.unlink()

    def test_retries_and_cycle_rejection(self) -> None:
        wf = {
            "id": "wf_retry",
            "name": "Retry Test",
            "nodes": [
                {"id": "r1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                {"id": "r2", "type": "code_python", "name": "Fail", "config": {"code": "1 / 0", "retries": 2, "retry_delay_s": 0.1}},
            ],
            "edges": [{"id": "e1", "source": "r1", "sourceHandle": "main", "target": "r2"}],
        }
        rec = asyncio.run(run_workflow(wf, {}))
        self.assertEqual(rec["status"], "error")
        self.assertEqual(rec["node_results"]["r2"]["attempts"], 3)

        cyc = {
            "id": "wf_cyc",
            "name": "Cycle",
            "nodes": [{"id": "a", "type": "set_fields", "name": "A", "config": {}}, {"id": "b", "type": "set_fields", "name": "B", "config": {}}],
            "edges": [{"id": "e1", "source": "a", "target": "b"}, {"id": "e2", "source": "b", "target": "a"}],
        }
        with self.assertRaises(ValueError):
            asyncio.run(run_workflow(cyc, {}))


class TestCronImporterCredentialsAndAPI(unittest.TestCase):
    def test_five_field_cron_and_n8n_importer(self) -> None:
        base = datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc).timestamp()
        self.assertFalse(server.is_schedule_due({"cron": "*/5 * * * *"}, base, base + 240))
        self.assertTrue(server.is_schedule_due({"cron": "*/5 * * * *"}, base, base + 300))

        n8n_json = {
            "name": "Sample n8n Flow",
            "nodes": [
                {"id": "1", "name": "Manual", "type": "n8n-nodes-base.manualTrigger", "position": [100, 200], "parameters": {}},
                {"id": "2", "name": "Check", "type": "n8n-nodes-base.if", "position": [360, 200], "parameters": {}},
                {"id": "3", "name": "Yes", "type": "n8n-nodes-base.slack", "position": [620, 120], "parameters": {}},
                {"id": "4", "name": "No", "type": "n8n-nodes-base.splitOut", "position": [620, 280], "parameters": {}},
            ],
            "connections": {
                "Manual": {"main": [[{"node": "Check", "type": "main", "index": 0}]]},
                "Check": {"main": [[{"node": "Yes", "type": "main", "index": 0}], [{"node": "No", "type": "main", "index": 0}]]},
            },
        }
        wf = import_n8n_workflow(n8n_json)
        types = {n["name"]: n["type"] for n in wf["nodes"]}
        self.assertEqual(types["Yes"], "notify_webhook")
        self.assertEqual(types["No"], "split_out")

    def test_full_api_sse_credentials_webhook_hmac_prune_and_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    # 69 built-ins + 2 drop-in plugins = 71 nodes
                    r = client.get("/api/nodes")
                    self.assertEqual(r.status_code, 200)
                    nodes = r.json()["nodes"]
                    self.assertEqual(len(nodes), 71)
                    node_types = {n["type"] for n in nodes}
                    self.assertIn("pipeline_run", node_types)
                    self.assertIn("databricks_sql", node_types)
                    self.assertIn("sql_analytics", node_types)
                    self.assertIn("excel_template", node_types)
                    self.assertIn("doc_template", node_types)
                    self.assertIn("form_trigger", node_types)
                    self.assertIn("chat_trigger", node_types)
                    self.assertIn("sql_poll_trigger", node_types)
                    self.assertIn("validate_data", node_types)
                    self.assertIn("public_finance_data", node_types)
                    self.assertIn("reconcile_datasets", node_types)
                    self.assertIn("number_check", node_types)
                    self.assertIn("parallel_map", node_types)
                    self.assertIn("imap_trigger", node_types)
                    self.assertIn("ms_graph_mail_trigger", node_types)
                    self.assertIn("guardrails", node_types)
                    self.assertIn("mcp_client", node_types)
                    self.assertIn("structured_extract", node_types)
                    self.assertIn("rag_chunker", node_types)
                    self.assertIn("rag_answer", node_types)
                    self.assertIn("ms_graph", node_types)
                    self.assertIn("google_workspace", node_types)
                    self.assertIn("sftp_transfer", node_types)
                    self.assertIn("folder_watcher", node_types)
                    self.assertIn("compare_datasets", node_types)
                    self.assertIn("smtp_send", node_types)
                    self.assertIn("db_query", node_types)
                    self.assertIn("plugin_csv", node_types)
                    self.assertIn("plugin_rss_feed", node_types)

                    # Health + Plugin hot-reload
                    self.assertEqual(client.get("/api/health").json()["nodes"], 71)
                    self.assertEqual(client.post("/api/plugins/reload", json={}).json()["count"], 71)

                    # Typed Credentials CRUD + Header Injection (Bearer, Basic, API Key)
                    c1 = client.post("/api/credentials", json={"name": "Stripe", "kind": "bearer", "data": {"token": "tok_live_999"}})
                    self.assertEqual(c1.status_code, 200)
                    c2 = client.post("/api/credentials", json={"name": "ERP Basic", "kind": "basic", "data": {"username": "ops", "password": "pw"}})
                    self.assertEqual(c2.status_code, 200)
                    c3 = client.post("/api/credentials", json={"name": "XKey", "kind": "api_key_header", "data": {"header_name": "X-Custom-Key", "api_key": "k123"}})
                    self.assertEqual(c3.status_code, 200)

                    h_bearer = asyncio.run(_apply_credential_headers("Stripe", {}, server.store))
                    self.assertEqual(h_bearer["Authorization"], "Bearer tok_live_999")
                    h_basic = asyncio.run(_apply_credential_headers("ERP Basic", {}, server.store))
                    self.assertTrue(h_basic["Authorization"].startswith("Basic "))
                    h_key = asyncio.run(_apply_credential_headers("XKey", {}, server.store))
                    self.assertEqual(h_key["X-Custom-Key"], "k123")

                    # Verify credentials encrypted at rest (no plaintext in SQLite)
                    conn = sqlite3.connect(db_path)
                    try:
                        raw_cred = conn.execute("SELECT data_enc FROM credentials WHERE name = 'Stripe'").fetchone()[0]
                    finally:
                        conn.close()
                    self.assertTrue(raw_cred.startswith("fernet:"))
                    self.assertNotIn("tok_live_999", raw_cred)

                    # Live SSE streaming run on 4th seeded workflow (Parallel + Error Port + Sub-Workflow + CSV Plugin)
                    with client.stream("POST", "/api/workflows/wf_resilient_parallel/run-stream", json={}) as resp:
                        self.assertEqual(resp.status_code, 200)
                        events = []
                        for line in resp.iter_lines():
                            if line.startswith("data: "):
                                events.append(json.loads(line[6:]))
                    ev_types = [e["event"] for e in events]
                    self.assertIn("run_start", ev_types)
                    self.assertIn("node_start", ev_types)
                    self.assertIn("node_done", ev_types)
                    self.assertEqual(events[-1]["event"], "run_done")
                    final_ex = events[-1]["execution"]
                    self.assertEqual(final_ex["status"], "success")
                    self.assertEqual(final_ex["node_results"]["r2"]["status"], "handled_error")
                    self.assertEqual(final_ex["node_results"]["r5"]["status"], "success")
                    self.assertEqual(final_ex["node_results"]["r5"]["outputs"]["main"][0]["queue"], "manager_approval")
                    self.assertEqual(final_ex["node_results"]["r6"]["output_count"], 2)

                    # Single-node test endpoint
                    sn = client.post("/api/workflows/wf_resilient_parallel/run-node/r3", json={})
                    self.assertEqual(sn.status_code, 200)
                    self.assertEqual(sn.json()["status"], "success")
                    self.assertEqual(sn.json()["output_count"], 2)

                    # Webhook HMAC-SHA256 & X-Webhook-Secret authentication
                    wf_wh = server.store.get_workflow("wf_webhook_triage")
                    wf_wh["nodes"][0]["config"]["webhook_secret"] = "my_top_secret"
                    server.store.save_workflow(wf_wh)

                    # Unauthenticated -> 401
                    self.assertEqual(client.post("/webhook/wf_webhook_triage", json={"amount": 500}).status_code, 401)
                    # Direct secret -> 202 queued (S5/E3), wait for job to complete
                    ok_direct = client.post(
                        "/webhook/wf_webhook_triage",
                        json={"invoice_id": "INV-1", "amount": 500},
                        headers={"X-Webhook-Secret": "my_top_secret"},
                    )
                    self.assertEqual(ok_direct.status_code, 202)
                    ex1_id = ok_direct.json()["execution_id"]
                    for _ in range(30):
                        ex1 = client.get(f"/api/executions/{ex1_id}").json()
                        if ex1["status"] not in ("queued", "running"):
                            break
                        time.sleep(0.05)
                    self.assertEqual(ex1["node_results"]["w4"]["outputs"]["main"][0]["queue"], "auto_approved")
                    # HMAC-SHA256 signature -> 202 queued, wait for completion
                    raw_payload = json.dumps({"invoice_id": "INV-2", "amount": 9000}).encode("utf-8")
                    sig = "sha256=" + hmac.new(b"my_top_secret", raw_payload, hashlib.sha256).hexdigest()
                    ok_hmac = client.post(
                        "/webhook/wf_webhook_triage",
                        content=raw_payload,
                        headers={"Content-Type": "application/json", "X-Hub-Signature-256": sig},
                    )
                    self.assertEqual(ok_hmac.status_code, 202)
                    ex2_id = ok_hmac.json()["execution_id"]
                    for _ in range(30):
                        ex2 = client.get(f"/api/executions/{ex2_id}").json()
                        if ex2["status"] not in ("queued", "running"):
                            break
                        time.sleep(0.05)
                    self.assertEqual(ex2["node_results"]["w3"]["outputs"]["main"][0]["queue"], "manager_approval")

                    # Execution pruning
                    pruned = client.delete("/api/executions/prune?keep=1")
                    self.assertEqual(pruned.status_code, 200)
                    self.assertGreaterEqual(pruned.json()["pruned"], 2)
                    self.assertEqual(len(client.get("/api/executions").json()["executions"]), 1)

                    # Headless CLI runner
                    rc = cli.main(["--db", str(db_path), "run", "wf_resilient_parallel"])
                    self.assertEqual(rc, 0)
            finally:
                server.store = orig_store
                server.job_queue = orig_queue


if __name__ == "__main__":
    unittest.main()
