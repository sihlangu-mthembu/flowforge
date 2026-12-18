"""B1 (OpenAPI 3 Auto-Node Gen + Local Mock Server), B5 (50-Node n8n Importer + Report), A7 (Workflow Evals), and A8 (NL Workflow Drafter) tests."""

from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from tests.test_helpers import local_test_client

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import cli  # noqa: E402
import flowforge.nodes as ff_nodes  # noqa: E402
import server  # noqa: E402
from flowforge.drafter import draft_workflow_from_prompt, validate_draft_workflow  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.importer import N8N_TYPE_MAP, convert_n8n_expression, import_n8n_workflow  # noqa: E402
from flowforge.openapi_gen import generate_openapi_nodes  # noqa: E402
from flowforge.plugins import load_plugins  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402


class _MockPetstoreHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path.startswith("/pets/42"):
            body = json.dumps({"id": 42, "name": "Buster", "status": "available"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        pass


class TestOpenAPIN8nEvalsAndDrafter(unittest.TestCase):
    def test_b1_openapi_petstore_generates_working_plugin_calling_local_mock(self) -> None:
        srv = HTTPServer(("127.0.0.1", 0), _MockPetstoreHandler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            petstore_spec = {
                "openapi": "3.0.3",
                "info": {"title": "Petstore", "version": "1.0.0"},
                "servers": [{"url": f"http://127.0.0.1:{port}"}],
                "components": {"securitySchemes": {"bearerAuth": {"type": "http", "scheme": "bearer"}}},
                "paths": {
                    "/pets/{petId}": {
                        "get": {
                            "operationId": "getPetById",
                            "summary": "Find pet by ID",
                            "parameters": [{"name": "petId", "in": "path", "required": True}],
                        }
                    }
                },
            }
            with tempfile.TemporaryDirectory() as tmp:
                pdir = Path(tmp)
                gen = generate_openapi_nodes(petstore_spec, write_plugin_file=True, plugins_dir=pdir)
                self.assertEqual(gen["count"], 1)
                self.assertEqual(gen["auth_hint"], "bearer")
                specs, handlers = load_plugins(pdir)
                self.assertEqual(len(specs), 1)
                ntype = specs[0]["type"]
                self.assertEqual(ntype, "openapi_petstore_getpetbyid")

                # Execute the generated plugin directly against our local mock Petstore server!
                out = asyncio.run(
                    handlers[ntype](
                        {"type": ntype, "config": {"param_petId": "{{ $json.pet_id }}"}},
                        [{"pet_id": 42}],
                        {"node_outputs": {}, "secrets": {}, "store": None},
                    )
                )
                self.assertEqual(out["main"][0]["status_code"], 200)
                self.assertEqual(out["main"][0]["data"]["name"], "Buster")
        finally:
            srv.shutdown()
            srv.server_close()

    def test_b5_wider_50_node_n8n_importer_expressions_and_report(self) -> None:
        self.assertGreaterEqual(len(N8N_TYPE_MAP), 50)
        expr, ch = convert_n8n_expression('={{ $("Fetch").item.json.amount }}')
        self.assertEqual(expr, '{{ $node["Fetch"].item.amount }}')
        self.assertGreaterEqual(ch, 2)

        raw = {
            "name": "Complex n8n Migration",
            "nodes": [
                {"id": "1", "name": "Hook", "type": "n8n-nodes-base.webhook", "position": [0, 0], "parameters": {"httpMethod": "POST"}},
                {"id": "2", "name": "Set", "type": "n8n-nodes-base.set", "position": [200, 0], "parameters": {"assignments": {"assignments": [{"name": "x", "value": "={{ $json['val'] }}"}]}}},
                {"id": "3", "name": "Custom", "type": "n8n-nodes-community.unknownWidget", "position": [400, 0], "parameters": {}},
                {"id": "4", "name": "Reply", "type": "n8n-nodes-base.respondToWebhook", "position": [600, 0], "parameters": {"responseCode": 201}},
            ],
            "connections": {
                "Hook": {"main": [[{"node": "Set"}]]},
                "Set": {"main": [[{"node": "Custom"}]]},
                "Custom": {"main": [[{"node": "Reply"}]]},
            },
        }
        wf = import_n8n_workflow(raw)
        rep = wf["import_report"]
        self.assertEqual(rep["total_nodes"], 4)
        self.assertEqual(rep["mapped_nodes"], 3)
        self.assertEqual(len(rep["unmapped_nodes"]), 1)
        self.assertEqual(rep["unmapped_nodes"][0]["n8n_type"], "n8n-nodes-community.unknownWidget")
        self.assertGreaterEqual(rep["converted_expressions"], 2)

    def test_a7_workflow_evals_regression_gate_and_a8_validated_drafter(self) -> None:
        # A8: Draft a workflow from plain English & verify strict validation
        draft = draft_workflow_from_prompt(
            "When a webhook with a PDF invoice arrives, extract supplier, subtotal, vat and total, check VAT is 15%, and post exceptions to Slack"
        )
        ok, errs = validate_draft_workflow(draft)
        self.assertTrue(ok, f"Draft errors: {errs}")
        types = [n["type"] for n in draft["nodes"]]
        self.assertIn("webhook_trigger", types)
        self.assertIn("extract_file", types)
        self.assertIn("structured_extract", types)
        self.assertIn("notify_webhook", types)
        self.assertTrue(draft["unsaved"])
        xs = [n["x"] for n in draft["nodes"]]
        ys = [n["y"] for n in draft["nodes"]]
        self.assertGreater(max(xs), min(xs), "Auto-layout must advance nodes horizontally across columns")
        self.assertGreaterEqual(min(ys), 60, "Auto-layout must keep all node y-coordinates positive")

        # Schema validator rejects hallucinated node types
        bad_ok, bad_errs = validate_draft_workflow({"nodes": [{"id": "x", "type": "fake_hallucinated_node"}], "edges": []})
        self.assertFalse(bad_ok)
        self.assertIn("Unknown node type", bad_errs[0])

        # A7: Workflow evals + CI exit code gating
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "a7.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    # Save 2 regression test cases on wf_webhook_triage
                    client.post(
                        "/api/workflows/wf_webhook_triage/eval-cases",
                        json={
                            "name": "High value routes to manager",
                            "trigger_payload": {"invoice_id": "E1", "amount": 5000},
                            "assertions": [
                                {"node_id": "w3", "field": "queue", "op": "equals", "expected": "manager_approval"},
                                {"node_id": "w3", "field": "amount", "op": "approx", "expected": 5000.0, "tolerance": 0.01},
                            ],
                        },
                    )
                    client.post(
                        "/api/workflows/wf_webhook_triage/eval-cases",
                        json={
                            "name": "Low value auto-approves",
                            "trigger_payload": {"invoice_id": "E2", "amount": 250},
                            "assertions": [
                                {"node_id": "w4", "field": "queue", "op": "equals", "expected": "auto_approved"},
                            ],
                        },
                    )
                    ev_rep = client.post("/api/workflows/wf_webhook_triage/eval?min_score=1.0", json={}).json()
                    self.assertTrue(ev_rep["gate_passed"])
                    self.assertEqual(ev_rep["score"], 1.0)
                    self.assertEqual(ev_rep["passed_cases"], 2)

                    # CLI eval exits 0 when passing
                    self.assertEqual(cli.main(["--db", str(db_path), "eval", "wf_webhook_triage", "--min-score", "1.0"]), 0)

                    # Add a failing expectation -> CLI eval exits 1!
                    client.post(
                        "/api/workflows/wf_webhook_triage/eval-cases",
                        json={
                            "name": "Expected fail gate",
                            "trigger_payload": {"invoice_id": "E3", "amount": 250},
                            "assertions": [{"node_id": "w4", "field": "queue", "op": "equals", "expected": "WRONG_QUEUE"}],
                        },
                    )
                    self.assertEqual(cli.main(["--db", str(db_path), "eval", "wf_webhook_triage", "--min-score", "1.0"]), 1)

                    # A8 API endpoint
                    d_resp = client.post("/api/workflows/draft", json={"prompt": "Daily schedule runs mandate check tool and emails report"})
                    self.assertEqual(d_resp.status_code, 200)
                    self.assertIn("schedule_trigger", [n["type"] for n in d_resp.json()["nodes"]])
            finally:
                server.store = orig_store
                server.job_queue = orig_queue


if __name__ == "__main__":
    unittest.main()
