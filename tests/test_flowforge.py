"""Unit and API tests for FlowForge."""

from __future__ import annotations

import asyncio
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from flowforge.engine import run_workflow  # noqa: E402
from flowforge.expressions import resolve_value  # noqa: E402
from flowforge.importer import import_n8n_workflow  # noqa: E402
from flowforge.storage import Store  # noqa: E402
import server  # noqa: E402


class TestExpressions(unittest.TestCase):
    def test_json_node_secret_and_interpolation(self) -> None:
        item = {"user": {"name": "Sihla"}, "items": [{"price": 250}]}
        nodes = {"Fetch": [{"rate": 18.5}]}
        secrets = {"API_KEY": "sk-test-123"}

        self.assertEqual(resolve_value("{{ $json.items[0].price }}", item, nodes, secrets), 250)
        self.assertEqual(resolve_value("Hello {{ $json.user.name }}!", item, nodes, secrets), "Hello Sihla!")
        self.assertEqual(resolve_value('{{ $node["Fetch"].json.rate }}', item, nodes, secrets), 18.5)
        self.assertEqual(resolve_value("{{ $secret.API_KEY }}", item, nodes, secrets), "sk-test-123")


class TestDAGEngineAndNodes(unittest.TestCase):
    def test_if_branch_routes_true_and_skips_false(self) -> None:
        wf = {
            "id": "wf_test",
            "name": "Branch Test",
            "nodes": [
                {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"amount": 2500}'}},
                {"id": "n2", "type": "if_branch", "name": "High?", "config": {"left": "{{ $json.amount }}", "operator": "gt", "right": "1000"}},
                {"id": "n3", "type": "set_fields", "name": "HighPath", "config": {"fields": '{"tier": "high"}', "keep_existing": True}},
                {"id": "n4", "type": "set_fields", "name": "LowPath", "config": {"fields": '{"tier": "low"}', "keep_existing": True}},
                {"id": "n5", "type": "code_python", "name": "Double", "config": {"code": "result = {**item, 'doubled': item['amount'] * 2}"}},
            ],
            "edges": [
                {"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"},
                {"id": "e2", "source": "n2", "sourceHandle": "true", "target": "n3"},
                {"id": "e3", "source": "n2", "sourceHandle": "false", "target": "n4"},
                {"id": "e4", "source": "n3", "sourceHandle": "main", "target": "n5"},
            ],
        }
        rec = asyncio.run(run_workflow(wf, {}))
        self.assertEqual(rec["status"], "success")
        self.assertEqual(rec["node_results"]["n3"]["status"], "success")
        self.assertEqual(rec["node_results"]["n4"]["status"], "skipped")
        self.assertEqual(rec["node_results"]["n5"]["outputs"]["main"][0]["doubled"], 5000)

    def test_split_filter_merge_and_sqlite_query(self) -> None:
        db_name = "_unit_test_orders.db"
        wf = {
            "id": "wf_sql",
            "name": "Split & SQLite",
            "nodes": [
                {
                    "id": "s1",
                    "type": "manual_trigger",
                    "name": "Batch",
                    "config": {
                        "payload": '{"orders": [{"id": "A1", "total": 900}, {"id": "A1", "total": 900}, {"id": "B2", "total": 120}]}'
                    },
                },
                {"id": "s2", "type": "split_out", "name": "Split", "config": {"field": "{{ $json.orders }}"}},
                {"id": "s3", "type": "merge_items", "name": "Dedupe", "config": {"mode": "dedupe_by_key", "dedupe_key": "id"}},
                {"id": "s4", "type": "filter_items", "name": "High", "config": {"left": "{{ $json.total }}", "operator": "gt", "right": "500"}},
                {
                    "id": "s5",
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
                    "id": "s6",
                    "type": "sql_query",
                    "name": "ReadBack",
                    "config": {"db_file": db_name, "setup_sql": "", "query": "SELECT id, total FROM t", "params": "[]"},
                },
            ],
            "edges": [
                {"id": "e1", "source": "s1", "sourceHandle": "main", "target": "s2"},
                {"id": "e2", "source": "s2", "sourceHandle": "main", "target": "s3"},
                {"id": "e3", "source": "s3", "sourceHandle": "main", "target": "s4"},
                {"id": "e4", "source": "s4", "sourceHandle": "main", "target": "s5"},
                {"id": "e5", "source": "s5", "sourceHandle": "main", "target": "s6"},
            ],
        }
        rec = asyncio.run(run_workflow(wf, {}))
        self.assertEqual(rec["status"], "success")
        self.assertEqual(rec["node_results"]["s3"]["output_count"], 2)  # deduped A1
        self.assertEqual(rec["node_results"]["s4"]["output_count"], 1)  # filtered >500
        self.assertEqual(rec["node_results"]["s6"]["outputs"]["main"], [{"id": "A1", "total": 900.0}])
        # Clean up test sqlite file
        test_db = ROOT / "data" / "workspace" / db_name
        if test_db.exists():
            test_db.unlink()

    def test_retries_are_counted_on_error(self) -> None:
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

    def test_cycle_is_rejected(self) -> None:
        wf = {
            "id": "wf_cyc",
            "name": "Cycle",
            "nodes": [
                {"id": "a", "type": "set_fields", "name": "A", "config": {}},
                {"id": "b", "type": "set_fields", "name": "B", "config": {}},
            ],
            "edges": [
                {"id": "e1", "source": "a", "target": "b"},
                {"id": "e2", "source": "b", "target": "a"},
            ],
        }
        with self.assertRaises(ValueError):
            asyncio.run(run_workflow(wf, {}))


class TestCronAndImporter(unittest.TestCase):
    def test_five_field_cron_due_check(self) -> None:
        base = datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc).timestamp()
        # Every 5 minutes: 10:04 -> False, 10:05 -> True
        self.assertFalse(server.is_schedule_due({"cron": "*/5 * * * *"}, base, base + 240))
        self.assertTrue(server.is_schedule_due({"cron": "*/5 * * * *"}, base, base + 300))

    def test_imports_n8n_nodes_and_if_connections(self) -> None:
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
                "Check": {
                    "main": [
                        [{"node": "Yes", "type": "main", "index": 0}],
                        [{"node": "No", "type": "main", "index": 0}],
                    ]
                },
            },
        }
        wf = import_n8n_workflow(n8n_json)
        self.assertEqual(wf["name"], "Sample n8n Flow")
        self.assertEqual(len(wf["nodes"]), 4)
        types = {n["name"]: n["type"] for n in wf["nodes"]}
        self.assertEqual(types["Yes"], "notify_webhook")
        self.assertEqual(types["No"], "split_out")
        handles = {e["sourceHandle"] for e in wf["edges"]}
        self.assertIn("true", handles)
        self.assertIn("false", handles)


class TestFastAPIEncryptionAndWebhook(unittest.TestCase):
    def test_fernet_encryption_crud_and_live_webhook(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test.db"
            orig_store = server.store
            server.store = Store(db_path)
            from flowforge.seed import seed_if_empty
            seed_if_empty(server.store)
            try:
                client = TestClient(server.app)
                r = client.get("/api/nodes")
                self.assertEqual(r.status_code, 200)
                self.assertEqual(len(r.json()["nodes"]), 16)

                # Fernet-encrypted secrets roundtrip + verify DB does NOT store plaintext
                secret_val = "sk-super-secret-value-999"
                self.assertEqual(client.post("/api/secrets", json={"key": "DEMO_KEY", "value": secret_val}).status_code, 200)
                self.assertEqual(server.store.get_secrets_map()["DEMO_KEY"], secret_val)

                conn = sqlite3.connect(db_path)
                try:
                    raw = conn.execute("SELECT value_b64 FROM secrets WHERE key = 'DEMO_KEY'").fetchone()[0]
                finally:
                    conn.close()
                self.assertTrue(raw.startswith("fernet:"))
                self.assertNotIn(secret_val, raw)

                # Live webhook execution on seeded wf_webhook_triage
                wh = client.post("/webhook/wf_webhook_triage", json={"invoice_id": "INV-9", "amount": 500})
                self.assertEqual(wh.status_code, 200)
                body = wh.json()
                self.assertEqual(body["status"], "success")
                self.assertEqual(body["trigger_type"], "webhook")
                self.assertEqual(body["node_results"]["w4"]["status"], "success")
                self.assertEqual(body["node_results"]["w3"]["status"], "skipped")
                self.assertEqual(body["node_results"]["w4"]["outputs"]["main"][0]["queue"], "auto_approved")
            finally:
                server.store = orig_store


if __name__ == "__main__":
    unittest.main()
