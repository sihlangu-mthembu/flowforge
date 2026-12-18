"""Tests for A3 Function-Calling Agent + Memory, A5 Hybrid RAG + Citation Checks, and B3 Enterprise Connectors."""

from __future__ import annotations

import asyncio
import json
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import AsyncMock, patch

from tests.test_helpers import local_test_client

import server
from flowforge.engine import run_workflow
from flowforge.queue import JobQueue
from flowforge.rag import chunk_document, embed_local_hash, hybrid_search, verify_citations
from flowforge.seed import seed_if_empty
from flowforge.storage import Store


class _MockEnterpriseHandler(BaseHTTPRequestHandler):
    recorded: list[tuple[str, str, dict | None]] = []

    def do_GET(self):
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            self.send_response(401)
            self.end_headers()
            return
        _MockEnterpriseHandler.recorded.append(("GET", self.path, None))
        if self.path.startswith("/me/messages"):
            body = {"value": [{"id": "m1", "subject": "Custodian Statement"}]}
        elif self.path.startswith("/gmail/v1/users/me/messages"):
            body = {"messages": [{"id": "gm1", "threadId": "t1"}]}
        elif self.path.startswith("/v4/spreadsheets/"):
            body = {"values": [["Invoice", "Amount"], ["INV-1", "1000"]]}
        else:
            body = {"value": []}
        raw = json.dumps(body).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_POST(self):
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            self.send_response(401)
            self.end_headers()
            return
        n = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(n).decode("utf-8")) if n else {}
        _MockEnterpriseHandler.recorded.append(("POST", self.path, payload))
        raw = json.dumps({"ok": True, "path": self.path}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, fmt, *args):
        return


class TestAgentRAGAndConnectors(unittest.TestCase):
    def test_a3_native_function_calling_agent_memory_subworkflow_and_side_effect_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "a3.db")
            seed_if_empty(store)

            # Sequence of mocked native function-calling responses:
            # Run 1: step 1 calls python_eval + sub-workflow triage_invoice; step 2 returns final answer.
            # Run 2 (same session_id): verifies SQLite memory loaded prior 2 turns, then requests side-effect tool -> paused!
            responses = [
                {
                    "text": "",
                    "tool_calls": [
                        {"id": "c1", "name": "python_eval", "arguments": {"expr": "1000 * 1.15"}},
                        {"id": "c2", "name": "triage_invoice", "arguments": {"payload": {"invoice_id": "A3-1", "amount": 5000}}},
                    ],
                    "usage": {"provider": "ollama", "model": "llama3.2", "prompt_tokens": 50, "completion_tokens": 20, "total_tokens": 70, "cost_usd": 0.0, "latency_ms": 15.0},
                },
                {
                    "text": "VAT inclusive total is 1150.0 and invoice A3-1 routed to manager_approval.",
                    "tool_calls": [],
                    "usage": {"provider": "ollama", "model": "llama3.2", "prompt_tokens": 90, "completion_tokens": 25, "total_tokens": 115, "cost_usd": 0.0, "latency_ms": 18.0},
                },
                {
                    "text": "",
                    "tool_calls": [
                        {"id": "c3", "name": "pay_vendor", "arguments": {"vendor": "Acme", "amount": 1150.0}},
                    ],
                    "usage": {"provider": "ollama", "model": "llama3.2", "prompt_tokens": 80, "completion_tokens": 15, "total_tokens": 95, "cost_usd": 0.0, "latency_ms": 12.0},
                },
            ]
            seen_messages: list[list[dict]] = []

            async def _fake_call_llm_with_tools(**kwargs):
                seen_messages.append(list(kwargs["messages"]))
                return responses.pop(0)

            wf = {
                "id": "wf_agent_test",
                "name": "Agent Tool + Memory Test",
                "nodes": [
                    {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"session_id": "sess_cfo_1", "goal": "Calculate 1000*1.15 and triage invoice A3-1"}'}},
                    {
                        "id": "n2",
                        "type": "ai_agent",
                        "name": "Finance Agent",
                        "config": {
                            "provider": "ollama",
                            "model": "llama3.2",
                            "goal": "{{ $json.goal }}",
                            "session_id": "{{ $json.session_id }}",
                            "memory_window": 10,
                            "require_approval_for_side_effects": True,
                            "side_effect_gate_mode": "pause",
                            "workflow_tools": json.dumps([
                                {"name": "triage_invoice", "workflow_id": "wf_webhook_triage", "description": "Triage an invoice", "side_effects": False},
                                {"name": "pay_vendor", "workflow_id": "wf_webhook_triage", "description": "Disburse vendor payment", "side_effects": True},
                            ]),
                        },
                    },
                ],
                "edges": [{"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2", "targetHandle": "main"}],
            }

            with patch("flowforge.agent.call_llm_with_tools", new=AsyncMock(side_effect=_fake_call_llm_with_tools)):
                # Turn 1: executes python_eval + sub-workflow tool and saves turn to SQLite memory
                res1 = asyncio.run(run_workflow(wf, {}, store=store))
                self.assertEqual(res1["status"], "success")
                out1 = res1["node_results"]["n2"]["outputs"]["main"][0]
                self.assertIn("1150.0", out1["agent_answer"])
                self.assertEqual(len(out1["agent_steps"]), 2)
                self.assertEqual(out1["agent_steps"][0]["tool"], "python_eval")
                self.assertEqual(out1["agent_steps"][0]["observation"], "1150.0")
                self.assertEqual(out1["agent_steps"][1]["tool"], "triage_invoice")
                self.assertIn("manager_approval", out1["agent_steps"][1]["observation"])

                # SQLite memory now has 2 messages (user + assistant)
                mem = store.get_agent_memory("sess_cfo_1")
                self.assertEqual(len(mem), 2)

                # Turn 2: loads memory turns AND pauses for Human Approval when model tries side-effect tool `pay_vendor`!
                res2 = asyncio.run(
                    run_workflow(
                        wf,
                        {},
                        trigger_payload={"session_id": "sess_cfo_1", "goal": "Now pay the vendor"},
                        store=store,
                    )
                )
                self.assertEqual(res2["status"], "waiting")
                # Turn 2 received the 2 memory turns + new user message = 3 messages
                self.assertEqual(len(seen_messages[-1]), 3)
                waits = store.list_waits(status="pending")
                self.assertEqual(len(waits), 1)
                self.assertIn("pay_vendor", waits[0]["title"])

            # Turn 3 in Simulate Mode: side-effect tool is simulated instead of pausing or executing!
            sim_responses = [
                {
                    "text": "",
                    "tool_calls": [{"id": "c4", "name": "pay_vendor", "arguments": {"vendor": "Acme", "amount": 500}}],
                    "usage": {"provider": "ollama", "model": "llama3.2", "prompt_tokens": 40, "completion_tokens": 10, "total_tokens": 50, "cost_usd": 0.0, "latency_ms": 5.0},
                },
                {
                    "text": "Simulated vendor payment dry-run complete.",
                    "tool_calls": [],
                    "usage": {"provider": "ollama", "model": "llama3.2", "prompt_tokens": 50, "completion_tokens": 10, "total_tokens": 60, "cost_usd": 0.0, "latency_ms": 5.0},
                },
            ]
            with patch("flowforge.agent.call_llm_with_tools", new=AsyncMock(side_effect=sim_responses)):
                res3 = asyncio.run(run_workflow(wf, {}, store=store, simulate=True))
                self.assertEqual(res3["status"], "success")
                out3 = res3["node_results"]["n2"]["outputs"]["main"][0]
                self.assertTrue(out3["agent_steps"][0]["simulated"])

    def test_a5_hybrid_rag_citation_verifier_and_seeded_workflow(self) -> None:
        # Unit check on heading-aware chunking + hybrid BM25/vector search + citation verification
        chunks = chunk_document(
            pages=[
                "# Mandate Limits\nSingle issuer exposure shall not exceed 10% of portfolio NAV.",
                "# Fee Schedule\nAnnual management fee is 0.75% billed quarterly.",
            ],
            doc_name="policy.pdf",
        )
        self.assertEqual(len(chunks), 2)
        self.assertEqual(chunks[0]["page"], 1)
        self.assertEqual(chunks[1]["page"], 2)
        for c in chunks:
            c["vector"] = embed_local_hash(c["text"])

        hits = hybrid_search(chunks, "single issuer exposure NAV limit", embed_local_hash("single issuer exposure NAV limit"), top_k=2, alpha=0.5)
        self.assertEqual(hits[0]["chunk_id"], chunks[0]["chunk_id"])

        # Valid citation passes
        cid0 = chunks[0]["chunk_id"]
        ok_good, det_good = verify_citations(
            f'According to [cite:{cid0}], "Single issuer exposure shall not exceed 10% of portfolio NAV."',
            hits,
        )
        self.assertTrue(ok_good, det_good)

        # Hallucinated chunk ID + fabricated quote fails -> routed to review!
        ok_bad, det_bad = verify_citations(
            'Per [cite:nonexistent_p9_c1], "Portfolio may invest 90% in a single issuer without approval."',
            hits,
        )
        self.assertFalse(ok_bad)
        self.assertGreaterEqual(len(det_bad["citation_errors"]), 2)

        # End-to-end API run of seeded wf_rag_policy_qa
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "a5.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    run = client.post("/api/workflows/wf_rag_policy_qa/run", json={}).json()
                    self.assertEqual(run["status"], "success")
                    self.assertEqual(run["node_results"]["rg6"]["outputs"]["main"][0]["status"], "VERIFIED_CITATIONS")
                    self.assertEqual(run["node_results"]["rg7"]["status"], "skipped")
            finally:
                server.store = orig_store
                server.job_queue = orig_queue

    def test_b3_ms_graph_google_workspace_sftp_and_folder_watcher(self) -> None:
        _MockEnterpriseHandler.recorded = []
        srv = HTTPServer(("127.0.0.1", 0), _MockEnterpriseHandler)
        port = srv.server_address[1]
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        base = f"http://127.0.0.1:{port}"

        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "b3.db")
            store.save_credential("M365OAuth", "oauth2", {"access_token": "ms-tok-123"})
            store.save_credential("GoogleOAuth", "oauth2", {"access_token": "gg-tok-456"})

            try:
                wf = {
                    "id": "wf_b3_test",
                    "name": "B3 Enterprise Connectors",
                    "nodes": [
                        {"id": "b1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"msg": "NAV Pack Ready"}'}},
                        {"id": "b2", "type": "ms_graph", "name": "List Outlook", "config": {"credential": "M365OAuth", "operation": "outlook_list_mail", "api_base_url": base}},
                        {"id": "b3", "type": "ms_graph", "name": "Send Outlook", "config": {"credential": "M365OAuth", "operation": "outlook_send_mail", "to_addr": "ops@fund.co.za", "subject": "Pack", "body": "{{ $json.msg }}", "api_base_url": base}},
                        {"id": "b4", "type": "google_workspace", "name": "List Gmail", "config": {"credential": "GoogleOAuth", "operation": "gmail_list_messages", "api_base_url": base}},
                        {"id": "b5", "type": "google_workspace", "name": "Append Sheet", "config": {"credential": "GoogleOAuth", "operation": "sheets_append_row", "spreadsheet_id": "sheet123", "range": "Log!A1", "row_values": '["INV-9", 2500]', "api_base_url": base}},
                    ],
                    "edges": [
                        {"id": "be1", "source": "b1", "sourceHandle": "main", "target": "b2", "targetHandle": "main"},
                        {"id": "be2", "source": "b2", "sourceHandle": "main", "target": "b3", "targetHandle": "main"},
                        {"id": "be3", "source": "b3", "sourceHandle": "main", "target": "b4", "targetHandle": "main"},
                        {"id": "be4", "source": "b4", "sourceHandle": "main", "target": "b5", "targetHandle": "main"},
                    ],
                }
                # Live call against local mock server
                res = asyncio.run(run_workflow(wf, {}, store=store))
                self.assertEqual(res["status"], "success")
                self.assertEqual(res["node_results"]["b2"]["outputs"]["main"][0]["messages"][0]["subject"], "Custodian Statement")
                self.assertTrue(res["node_results"]["b3"]["outputs"]["main"][0]["sent"])
                self.assertEqual(res["node_results"]["b4"]["outputs"]["main"][0]["messages"][0]["id"], "gm1")
                self.assertTrue(res["node_results"]["b5"]["outputs"]["main"][0]["sheets_response"]["ok"])

                # Simulate Mode intercepts write operations (send mail + append sheet) with zero POST requests!
                _MockEnterpriseHandler.recorded = []
                sim_res = asyncio.run(run_workflow(wf, {}, store=store, simulate=True))
                self.assertEqual(sim_res["status"], "success")
                self.assertTrue(sim_res["node_results"]["b3"]["outputs"]["main"][0]["simulated"])
                self.assertTrue(sim_res["node_results"]["b5"]["outputs"]["main"][0]["simulated"])
                self.assertEqual([m for m, _, _ in _MockEnterpriseHandler.recorded if m == "POST"], [])

                # SFTP local_mirror roundtrip + Folder Watcher stateful polling
                from flowforge.integrations import WORKSPACE_DIR

                test_sub = f"test_b3_{Path(tmp).name}"
                mirror_dir = WORKSPACE_DIR / test_sub
                mirror_dir.mkdir(parents=True, exist_ok=True)
                try:
                    sample_f = mirror_dir / "custodian.csv"
                    sample_f.write_text("id,amount\nC1,4200\n", encoding="utf-8")

                    wf_poll = {
                        "id": "wf_poll_sftp",
                        "name": "Watch & Mirror",
                        "nodes": [
                            {"id": "fw1", "type": "folder_watcher", "name": "Watch Inbox", "config": {"folder": test_sub, "glob_pattern": "*.csv"}},
                            {"id": "sf1", "type": "sftp_transfer", "name": "Archive Upload", "config": {"protocol": "local_mirror", "host": test_sub, "operation": "upload", "remote_path": "archived/custodian_copy.csv"}},
                        ],
                        "edges": [{"id": "fe1", "source": "fw1", "sourceHandle": "main", "target": "sf1", "targetHandle": "main"}],
                    }
                    # Poll 1 detects new file & uploads archive copy
                    p1 = asyncio.run(run_workflow(wf_poll, {}, store=store))
                    self.assertEqual(p1["status"], "success")
                    self.assertEqual(p1["node_results"]["fw1"]["output_count"], 1)
                    self.assertEqual(p1["node_results"]["fw1"]["outputs"]["main"][0]["event"], "created")
                    self.assertTrue((mirror_dir / "archived" / "custodian_copy.csv").exists())

                    # Poll 2 remembers seen state -> 0 items emitted!
                    p2 = asyncio.run(run_workflow(wf_poll, {}, store=store))
                    self.assertEqual(p2["status"], "success")
                    self.assertEqual(p2["node_results"]["fw1"]["output_count"], 0)

                    # Modify file -> Poll 3 emits 'modified' event!
                    sample_f.write_text("id,amount\nC1,4200\nC2,9100\n", encoding="utf-8")
                    p3 = asyncio.run(run_workflow(wf_poll, {}, store=store))
                    self.assertEqual(p3["node_results"]["fw1"]["output_count"], 1)
                    self.assertEqual(p3["node_results"]["fw1"]["outputs"]["main"][0]["event"], "modified")
                finally:
                    import shutil

                    shutil.rmtree(mirror_dir, ignore_errors=True)
            finally:
                srv.shutdown()
                srv.server_close()


if __name__ == "__main__":
    unittest.main()
