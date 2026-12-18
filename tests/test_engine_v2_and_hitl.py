"""Tests for FlowForge v2 Engine Depth (E10-E14) and Human-in-the-Loop (H: Review Queue, Edit-Before-Approve, Four-Eyes, Escalation)."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import server  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.rate_limit import acquire_credential_slot  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402
from tests.test_helpers import local_test_client  # noqa: E402


class TestEngineE10ToE14AndHITL(unittest.TestCase):
    def test_e10_1000_items_batches_of_50_concurrency_4_ordered(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "e10.db")
            # Loop body sub-workflow sums batch count and tags batch_index
            store.save_workflow(
                {
                    "id": "wf_batch_body",
                    "name": "Batch Body",
                    "nodes": [
                        {"id": "b1", "type": "manual_trigger", "name": "In", "config": {"payload": "{}"}},
                        {"id": "b2", "type": "set_fields", "name": "Tag", "config": {"fields": '{"handled_batch": "{{ $json.batch_index }}", "handled_count": "{{ $json.count }}"}', "keep_existing": False}},
                    ],
                    "edges": [{"id": "e1", "source": "b1", "sourceHandle": "main", "target": "b2"}],
                }
            )
            items_1000 = [{"idx": i, "val": i * 2} for i in range(1000)]
            wf = {
                "id": "wf_e10_loop",
                "name": "1000 Item Batch Loop",
                "nodes": [
                    {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                    {
                        "id": "n2",
                        "type": "loop_paginate",
                        "name": "Batch 50 x 4",
                        "config": {
                            "mode": "chunk_batches",
                            "batch_size": 50,
                            "max_pages": 50,
                            "concurrency": 4,
                            "sub_workflow_id": "wf_batch_body",
                        },
                    },
                ],
                "edges": [{"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"}],
            }
            res = asyncio.run(run_workflow(wf, {}, trigger_payload=items_1000, store=store))
            self.assertEqual(res["status"], "success")
            batches = res["node_results"]["n2"]["outputs"]["main"]
            self.assertEqual(len(batches), 20)
            self.assertEqual([b["batch_index"] for b in batches], list(range(20)))
            self.assertTrue(all(b["count"] == 50 for b in batches))
            self.assertLessEqual(batches[0]["_peak_in_flight"], 4)
            self.assertEqual(batches[19]["result"]["handled_batch"], 19)

    def test_e11_parallel_map_partial_failures_and_e12_typed_subworkflows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orig_store = server.store
            server.store = Store(Path(tmp) / "e11_e12.db")
            try:
                # E12: Typed sub-workflow declaring input_schema
                server.store.save_workflow(
                    {
                        "id": "wf_typed_worker",
                        "name": "Typed Item Processor",
                        "mcp_exposed": True,
                        "settings": {
                            "input_schema": {
                                "type": "object",
                                "properties": {"fund_id": {"type": "string"}, "amount": {"type": "number"}},
                                "required": ["fund_id", "amount"],
                            }
                        },
                        "nodes": [
                            {"id": "w1", "type": "manual_trigger", "name": "In", "config": {"payload": "{}"}},
                            {
                                "id": "w2",
                                "type": "code_python",
                                "name": "Check Positive",
                                "config": {"code": "if items[0]['amount'] < 0:\n    raise ValueError('negative amount')\nresult = [{**items[0], 'doubled': items[0]['amount'] * 2}]"},
                            },
                        ],
                        "edges": [{"id": "e1", "source": "w1", "sourceHandle": "main", "target": "w2"}],
                    }
                )

                # E11: Parallel map over 4 valid items + 1 failing item (fail_fast=False)
                map_wf = {
                    "id": "wf_map_runner",
                    "name": "Map Runner",
                    "nodes": [
                        {"id": "m1", "type": "manual_trigger", "name": "In", "config": {"payload": "{}"}},
                        {
                            "id": "m2",
                            "type": "parallel_map",
                            "name": "Map Items",
                            "config": {"workflow_id": "wf_typed_worker", "concurrency": 3, "fail_fast": False},
                        },
                    ],
                    "edges": [{"id": "e1", "source": "m1", "sourceHandle": "main", "target": "m2"}],
                }
                payload = [
                    {"fund_id": "F1", "amount": 10},
                    {"fund_id": "F2", "amount": -5},
                    {"fund_id": "F3", "amount": 30},
                    {"fund_id": "F4", "amount": 40},
                ]
                res = asyncio.run(run_workflow(map_wf, {}, trigger_payload=payload, store=server.store))
                self.assertEqual(res["status"], "success")
                ok_outs = res["node_results"]["m2"]["outputs"]["main"]
                err_outs = res["node_results"]["m2"]["outputs"]["error"]
                self.assertEqual(len(ok_outs), 3)
                self.assertEqual(len(err_outs), 1)
                self.assertIn("negative amount", err_outs[0]["error"])

                # E12: Caller missing required `fund_id` fails 422 validation on save!
                with local_test_client() as client:
                    bad_caller = {
                        "id": "wf_bad_caller",
                        "name": "Missing Required Field Caller",
                        "nodes": [
                            {"id": "c1", "type": "manual_trigger", "name": "In", "config": {"payload": '{"amount": 100}'}},
                            {"id": "c2", "type": "sub_workflow", "name": "Call", "config": {"workflow_id": "wf_typed_worker"}},
                        ],
                        "edges": [{"id": "e1", "source": "c1", "sourceHandle": "main", "target": "c2"}],
                    }
                    r_bad = client.post("/api/workflows", json=bad_caller)
                    self.assertEqual(r_bad.status_code, 422)
                    self.assertIn("fund_id", json.dumps(r_bad.json()))

                    # MCP tools/list exposes the declared input_schema!
                    with patch.dict(os.environ, {"FLOWFORGE_MCP_TOKEN": "tok_e12"}):
                        tlist = client.post(
                            "/mcp",
                            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
                            headers={"Authorization": "Bearer tok_e12"},
                        ).json()["result"]["tools"]
                        typed_t = next(t for t in tlist if t["name"] == "wf_typed_worker")
                        self.assertEqual(typed_t["inputSchema"]["required"], ["fund_id", "amount"])
            finally:
                server.store = orig_store

    def test_e13_idempotency_ledger_and_e14_concurrency_key_plus_rate_limits(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e13_e14.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            try:
                # E13: Idempotency ledger prevents duplicate SMTP sends on replay & reports status in simulate mode!
                sent_emails = []
                wf_idem = {
                    "id": "wf_idem_pay",
                    "name": "Idempotent Payment Notice",
                    "nodes": [
                        {"id": "p1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"payment_id": "PAY-88", "email": "ops@fund.co.za"}'}},
                        {
                            "id": "p2",
                            "type": "smtp_send",
                            "name": "Send Notice",
                            "config": {"host": "localhost", "to_addr": "{{ $json.email }}", "subject": "Paid {{ $json.payment_id }}", "body": "Done"},
                            "settings": {"idempotency_key": "notice:{{ $json.payment_id }}"},
                        },
                    ],
                    "edges": [{"id": "e1", "source": "p1", "sourceHandle": "main", "target": "p2"}],
                }
                with patch("flowforge.integrations._send_smtp_sync", side_effect=lambda *a: sent_emails.append(a)):
                    # Simulate before send -> would_send
                    sim1 = asyncio.run(run_workflow(wf_idem, {}, store=server.store, simulate=True))
                    self.assertEqual(sim1["node_results"]["p2"]["outputs"]["main"][0]["idempotency_status"], "would_send")
                    self.assertEqual(len(sent_emails), 0)

                    # Live run 1 -> sends once
                    r1 = asyncio.run(run_workflow(wf_idem, {}, store=server.store))
                    self.assertEqual(r1["node_results"]["p2"]["outputs"]["main"][0]["idempotency_status"], "sent")
                    self.assertEqual(len(sent_emails), 1)

                    # Replay with same payment_id -> skips duplicate! Zero extra sends!
                    r2 = asyncio.run(run_workflow(wf_idem, {}, store=server.store))
                    out2 = r2["node_results"]["p2"]["outputs"]["main"][0]
                    self.assertTrue(out2["skipped_duplicate"])
                    self.assertEqual(out2["idempotency_status"], "already_sent")
                    self.assertEqual(len(sent_emails), 1)

                    # Simulate after send -> already_sent
                    sim2 = asyncio.run(run_workflow(wf_idem, {}, store=server.store, simulate=True))
                    self.assertEqual(sim2["node_results"]["p2"]["outputs"]["main"][0]["idempotency_status"], "already_sent")

                # E14: Per-credential daily rate limit & RPS queuing
                asyncio.run(acquire_credential_slot(server.store, "cred_rl", rps=20.0, rpd=2))
                asyncio.run(acquire_credential_slot(server.store, "cred_rl", rps=20.0, rpd=2))
                with self.assertRaises(RuntimeError):
                    asyncio.run(acquire_credential_slot(server.store, "cred_rl", rps=20.0, rpd=2))

                # E14: Concurrency key (`{{ $json.fund }}`): at most 1 per fund, multiple funds in parallel!
                server.store.save_workflow(
                    {
                        "id": "wf_ckey",
                        "name": "Fund Serialized",
                        "settings": {"max_concurrency": 4, "concurrency_key": "{{ $json.fund }}"},
                        "nodes": [
                            {"id": "k1", "type": "webhook_trigger", "name": "Hook", "config": {"allowed_methods": "POST", "webhook_secret": "ck"}},
                            {"id": "k2", "type": "delay", "name": "Work", "config": {"seconds": 0.12}},
                        ],
                        "edges": [{"id": "e1", "source": "k1", "sourceHandle": "main", "target": "k2"}],
                    }
                )
                with local_test_client() as client:
                    ids = []
                    for fund in ("FundA", "FundA", "FundB", "FundB"):
                        r = client.post("/webhook/wf_ckey", json={"fund": fund}, headers={"X-Webhook-Secret": "ck"})
                        self.assertEqual(r.status_code, 202)
                        ids.append(r.json()["execution_id"])
                    deadline = time.perf_counter() + 8.0
                    while time.perf_counter() < deadline:
                        if all(server.store.get_execution(eid)["status"] == "success" for eid in ids):
                            break
                        time.sleep(0.05)
                    self.assertTrue(all(server.store.get_execution(eid)["status"] == "success" for eid in ids))
                    self.assertEqual(server.job_queue.peak_per_key["FundA"], 1)
                    self.assertEqual(server.job_queue.peak_per_key["FundB"], 1)
            finally:
                server.store = orig_store
                server.job_queue = orig_queue

    def test_h_review_queue_four_eyes_edit_before_approve_and_escalation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "hitl.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            server.store.save_workflow(
                {
                    "id": "wf_four_eyes",
                    "name": "Four-Eyes Invoice Review",
                    "nodes": [
                        {
                            "id": "f1",
                            "type": "manual_trigger",
                            "name": "Start",
                            "config": {
                                "payload": '{"invoice_id": "INV-4E", "started_by": "Alice", "fields": {"supplier": "Acmee", "total": 1000}, "quotes": {"supplier": "Supplier: Acme Ltd", "total": "Total: R1,150.00"}}'
                            },
                        },
                        {
                            "id": "f2",
                            "type": "human_approval",
                            "name": "Four-Eyes Gate",
                            "config": {
                                "title": "Four-Eyes Check {{ $json.invoice_id }}",
                                "summary": "Verify extracted supplier and total",
                                "required_approvers": 2,
                                "started_by": "{{ $json.started_by }}",
                                "editable_fields": "supplier,total",
                                "sla_minutes": 60,
                                "escalation_minutes": 0,
                                "escalation_action": "auto_reject",
                            },
                        },
                        {"id": "f3", "type": "set_fields", "name": "Approved", "config": {"fields": '{"final_state": "POSTED"}', "keep_existing": True}},
                        {"id": "f4", "type": "set_fields", "name": "Rejected", "config": {"fields": '{"final_state": "REJECTED"}', "keep_existing": True}},
                    ],
                    "edges": [
                        {"id": "e1", "source": "f1", "sourceHandle": "main", "target": "f2"},
                        {"id": "e2", "source": "f2", "sourceHandle": "approved", "target": "f3"},
                        {"id": "e3", "source": "f2", "sourceHandle": "rejected", "target": "f4"},
                    ],
                }
            )
            try:
                with local_test_client() as client:
                    run1 = client.post("/api/workflows/wf_four_eyes/run", json={}).json()
                    self.assertEqual(run1["status"], "waiting")
                    ex_id = run1["id"]

                    # Review Queue API & HTML page (protected by Host guard)
                    rq = client.get("/api/review-queue?workflow_id=wf_four_eyes").json()
                    self.assertEqual(rq["count"], 1)
                    tok = rq["items"][0]["token"]
                    self.assertEqual(rq["items"][0]["required_approvers"], 2)

                    rq_html = client.get("/review-queue")
                    self.assertEqual(rq_html.status_code, 200)
                    self.assertIn("Four-Eyes Check INV-4E", rq_html.text)
                    self.assertEqual(client.get("/review-queue", headers={"Host": "evil.com"}).status_code, 403)

                    # Approval page shows source quotes next to editable fields
                    ap_html = client.get(f"/approve/{ex_id}/{tok}").text
                    self.assertIn("Supplier: Acme Ltd", ap_html)
                    self.assertIn("edit__supplier", ap_html)

                    # 1) Four-eyes blocks initiator Alice from self-approving -> 403!
                    r_self = client.post(f"/approve/{ex_id}/{tok}", json={"approver": "Alice", "decision": "approved"})
                    self.assertEqual(r_self.status_code, 403)

                    # 2) Reviewer #1 (Bob) approves WITH edits -> 202 pending second approver + correction recorded!
                    r_bob = client.post(
                        f"/approve/{ex_id}/{tok}",
                        json={"approver": "Bob", "decision": "approved", "comment": "Fixed typo & VAT", "edits": {"supplier": "Acme Ltd", "total": 1150}},
                    )
                    self.assertEqual(r_bob.status_code, 202)
                    self.assertEqual(r_bob.json()["approvals_received"], 1)

                    corrs = client.get("/api/review-queue/corrections?workflow_id=wf_four_eyes").json()["corrections"]
                    self.assertEqual(len(corrs), 2)
                    self.assertEqual({c["field_name"] for c in corrs}, {"supplier", "total"})

                    # 3) Duplicate vote by Bob -> 409!
                    r_dup = client.post(f"/approve/{ex_id}/{tok}", json={"approver": "Bob", "decision": "approved"})
                    self.assertEqual(r_dup.status_code, 409)

                    # 4) Reviewer #2 (Carol) via Teams channel completes four-eyes -> resumes down approved branch with edits!
                    r_carol = client.post(
                        f"/approve/{ex_id}/{tok}",
                        json={"approver": "Carol", "decision": "approved", "comment": "Second sign-off", "channel": "teams"},
                    )
                    self.assertEqual(r_carol.status_code, 200)
                    done = r_carol.json()
                    self.assertEqual(done["status"], "success")
                    out = done["node_results"]["f3"]["outputs"]["main"][0]
                    self.assertEqual(out["final_state"], "POSTED")
                    self.assertEqual(out["supplier"], "Acme Ltd")
                    self.assertEqual(out["total"], 1150)
                    self.assertEqual(out["approvers"], ["Bob", "Carol"])
                    self.assertEqual(out["approval_channel"], "teams")

                    # 5) Durable escalation auto-reject when escalate_at is due!
                    run2 = client.post("/api/workflows/wf_four_eyes/run", json={}).json()
                    ex2_id = run2["id"]
                    tok2 = server.store.list_waits(status="pending")[0]["token"]
                    past = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat(timespec="seconds")
                    with server.store._conn() as conn:
                        conn.execute("UPDATE waits SET escalate_at = ?, escalate_action = 'auto_reject' WHERE token = ?", (past, tok2))
                    deadline = time.perf_counter() + 4.0
                    ex2 = None
                    while time.perf_counter() < deadline:
                        ex2 = client.get(f"/api/executions/{ex2_id}").json()
                        if ex2["status"] == "success":
                            break
                        time.sleep(0.1)
                    self.assertEqual(ex2["status"], "success")
                    self.assertEqual(ex2["node_results"]["f4"]["outputs"]["main"][0]["final_state"], "REJECTED")
            finally:
                server.store = orig_store
                server.job_queue = orig_queue


if __name__ == "__main__":
    unittest.main()
