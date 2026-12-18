"""E8 (Workflow Version History + Rollback + Byte-Identical Git Export/Import) and E9 (Run History Filters, Truncation Cap, Retention & Replay) tests."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

from tests.test_helpers import local_test_client

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import cli  # noqa: E402
import server  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store, canonical_workflow_json  # noqa: E402


class TestVersionsHistoryAndReplayE8E9(unittest.TestCase):
    def test_e8_version_history_and_exact_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e8.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            try:
                with local_test_client() as client:
                    v1_payload = {
                        "id": "wf_ver_test",
                        "name": "Original Flow",
                        "nodes": [{"id": "n1", "type": "manual_trigger", "name": "Start", "x": 80, "y": 160, "config": {"payload": '{"a": 1}'}}],
                        "edges": [],
                        "settings": {},
                    }
                    created = client.post("/api/workflows", json=v1_payload).json()
                    snap_v1 = canonical_workflow_json(created)

                    # Edit workflow -> v2
                    v2_payload = {
                        **v1_payload,
                        "name": "Modified Flow",
                        "nodes": [
                            *v1_payload["nodes"],
                            {"id": "n2", "type": "set_fields", "name": "Extra", "x": 340, "y": 160, "config": {"fields": '{"b": 2}'}},
                        ],
                        "edges": [{"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2", "targetHandle": "main"}],
                    }
                    client.put("/api/workflows/wf_ver_test", json=v2_payload)

                    versions = client.get("/api/workflows/wf_ver_test/versions").json()["versions"]
                    self.assertEqual(len(versions), 2)
                    self.assertEqual(versions[0]["version_num"], 2)
                    self.assertIn("+1 node", versions[0]["summary"])
                    self.assertIn("renamed", versions[0]["summary"])

                    # Rollback to v1 -> exact canonical JSON restored!
                    restored = client.post("/api/workflows/wf_ver_test/rollback/1", json={}).json()
                    self.assertEqual(canonical_workflow_json(restored), snap_v1)

                    versions_after = client.get("/api/workflows/wf_ver_test/versions").json()["versions"]
                    self.assertEqual(versions_after[0]["version_num"], 3)
                    self.assertIn("Rollback to v1", versions_after[0]["summary"])
            finally:
                server.store = orig_store
                server.job_queue = orig_queue

    def test_e8_cli_export_all_byte_identical_and_import_all_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db1 = root / "src.db"
            db2 = root / "dst.db"
            dir_a = root / "export_a"
            dir_b = root / "export_b"

            st1 = Store(db1)
            seed_if_empty(st1)

            self.assertEqual(cli.main(["--db", str(db1), "export-all", str(dir_a)]), 0)
            self.assertEqual(cli.main(["--db", str(db1), "export-all", str(dir_b)]), 0)

            files_a = sorted(dir_a.glob("*.json"))
            files_b = sorted(dir_b.glob("*.json"))
            self.assertGreaterEqual(len(files_a), 10)
            self.assertEqual([f.name for f in files_a], [f.name for f in files_b])
            for fa, fb in zip(files_a, files_b):
                self.assertEqual(fa.read_bytes(), fb.read_bytes(), f"Export not byte-identical for {fa.name}")

            # Import all into a fresh DB
            self.assertEqual(cli.main(["--db", str(db2), "import-all", str(dir_a)]), 0)
            st2 = Store(db2)
            self.assertEqual(len(st2.list_workflows()), len(st1.list_workflows()))
            for wf in st1.list_workflows():
                loaded = st2.get_workflow(wf["id"])
                self.assertIsNotNone(loaded)
                self.assertEqual(canonical_workflow_json(loaded), canonical_workflow_json(wf))

    def test_e9_truncation_cap_filters_retention_days_and_replay(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e9.db"
            orig_store = server.store
            orig_queue = server.job_queue
            # Low cap (2 KB) to verify E9 per-node storage truncation cleanly
            server.store = Store(db_path, max_node_bytes=2048)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    # Run with huge payload -> stored output truncated cleanly with note
                    big_str = "X" * 5000
                    big_run = client.post(
                        "/api/workflows/wf_webhook_triage/run",
                        json={"payload": {"invoice_id": "BIG-1", "amount": 5000, "blob": big_str}},
                    ).json()
                    self.assertTrue(big_run["node_results"]["w1"].get("truncated"))
                    self.assertIn("truncated", big_run["node_results"]["w1"].get("truncation_note", "").lower())

                    # Normal run with specific payload -> replay reproduces exact payload
                    r_norm = client.post(
                        "/api/workflows/wf_webhook_triage/run",
                        json={"payload": {"invoice_id": "REPLAY-7", "amount": 8800}},
                    ).json()
                    self.assertEqual(r_norm["node_results"]["w3"]["outputs"]["main"][0]["invoice_id"], "REPLAY-7")

                    replayed = client.post(f"/api/executions/{r_norm['id']}/replay", json={}).json()
                    self.assertEqual(replayed["trigger_type"], "replay")
                    self.assertEqual(replayed["status"], "success")
                    self.assertEqual(replayed["node_results"]["w3"]["outputs"]["main"][0]["invoice_id"], "REPLAY-7")
                    self.assertEqual(replayed["node_results"]["w3"]["outputs"]["main"][0]["amount"], 8800)

                    # Filters by status & trigger_type
                    replays_only = client.get("/api/executions?trigger_type=replay&status=success").json()["executions"]
                    self.assertEqual(len(replays_only), 1)
                    self.assertEqual(replays_only[0]["id"], replayed["id"])

                    # Retention pruning: older_than_days
                    with server.store._conn() as conn:
                        conn.execute(
                            "UPDATE executions SET started_at = '2020-01-01T00:00:00+00:00' WHERE id = ?",
                            (big_run["id"],),
                        )
                    pr = client.delete("/api/executions/prune?older_than_days=30").json()
                    self.assertEqual(pr["pruned"], 1)
                    self.assertIsNone(server.store.get_execution(big_run["id"]))
                    self.assertIsNotNone(server.store.get_execution(replayed["id"]))
            finally:
                server.store = orig_store
                server.job_queue = orig_queue


if __name__ == "__main__":
    unittest.main()
