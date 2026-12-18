"""Tests for FlowForge v2 AI-Directed Building (Strict 422 Validation, Node JSON Schemas, 10 MCP Authoring Tools, Version Diff, AGENTS.md) + U2 Fail-Safe + U4 Sample Payload."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import server  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.guardrails import inspect_guardrails  # noqa: E402
from flowforge.linter import lint_workflow  # noqa: E402
from flowforge.mcp_authoring import MCP_AUTHORING_TOOL_NAMES  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.rag import verify_citations  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402
from flowforge.tools import execute_allowlisted_tool  # noqa: E402
from tests.test_helpers import local_test_client  # noqa: E402


class TestAIAuthoringAndFailSafeV2(unittest.TestCase):
    def test_1_strict_validation_422_and_draft_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orig_store = server.store
            server.store = Store(Path(tmp) / "val.db")
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    # Exact broken workflow from specification -> 422 naming BOTH problems!
                    bad_wf = {
                        "name": "Broken",
                        "nodes": [{"id": "a", "type": "no_such_node"}],
                        "edges": [{"source": "a", "target": "zz"}],
                    }
                    r = client.post("/api/workflows", json=bad_wf)
                    self.assertEqual(r.status_code, 422)
                    errs = r.json()["errors"]
                    self.assertEqual(len(errs), 2)
                    probs = " ".join(e["problem"] for e in errs)
                    self.assertIn("no_such_node", probs)
                    self.assertIn("zz", probs)
                    for e in errs:
                        self.assertEqual(set(e.keys()), {"node_id", "field", "problem", "fix"})

                    # Unknown config field, bad enum, bad type, bad port, bad expression, and cycle
                    multi_bad = {
                        "name": "Many Bugs",
                        "nodes": [
                            {"id": "n1", "type": "manual_trigger", "config": {"payload": "{}", "bogus_field": 1}},
                            {"id": "n2", "type": "if_branch", "config": {"operator": "not_an_op", "left": "{{ $json.a + * }}", "right": "10"}},
                            {"id": "n3", "type": "webhook_trigger", "config": {"public": "yes_not_bool"}},
                        ],
                        "edges": [
                            {"source": "n1", "sourceHandle": "nonexistent_port", "target": "n2"},
                            {"source": "n2", "sourceHandle": "true", "target": "n1"},
                        ],
                    }
                    r_val = client.post("/api/workflows/validate", json=multi_bad).json()
                    self.assertFalse(r_val["valid"])
                    all_probs = " ".join(e["problem"] for e in r_val["errors"])
                    self.assertIn("bogus_field", all_probs)
                    self.assertIn("not_an_op", all_probs)
                    self.assertIn("Unparseable expression", all_probs)
                    self.assertIn("boolean", all_probs)
                    self.assertIn("nonexistent_port", all_probs)
                    self.assertIn("cycle", all_probs.lower())

                    # Draft flag allows saving incomplete work, but NEVER running it!
                    r_draft = client.post("/api/workflows", json={**bad_wf, "id": "wf_wip", "draft": True})
                    self.assertEqual(r_draft.status_code, 200)
                    self.assertTrue(r_draft.json()["draft"])
                    self.assertEqual(len(r_draft.json()["validation_errors"]), 2)

                    r_run_draft = client.post("/api/workflows/wf_wip/run", json={})
                    self.assertEqual(r_run_draft.status_code, 422)
                    self.assertIn("draft", json.dumps(r_run_draft.json()).lower())
            finally:
                server.store = orig_store

    def test_2_node_json_schema_and_generated_docs_page(self) -> None:
        with local_test_client() as client:
            r = client.get("/api/nodes/structured_extract/schema")
            self.assertEqual(r.status_code, 200)
            sch = r.json()
            self.assertEqual(sch["type"], "structured_extract")
            self.assertIn("config_schema", sch)
            self.assertIn("provider", sch["config_schema"]["properties"])
            self.assertIn("enum", sch["config_schema"]["properties"]["provider"])
            self.assertIn("auto", sch["output_ports"])
            self.assertIn("review", sch["output_ports"])
            self.assertIn("example_item", sch["output_ports"]["auto"])
            self.assertIn("example_node", sch)
            self.assertEqual(sch["example_node"]["type"], "structured_extract")
            self.assertIn("text_source", sch["expression_fields"])

            self.assertEqual(client.get("/api/nodes/no_such_type/schema").status_code, 404)

            # Generated HTML docs page
            docs = client.get("/docs/nodes")
            self.assertEqual(docs.status_code, 200)
            self.assertIn("FlowForge Node Schema Reference", docs.text)
            self.assertIn("structured_extract", docs.text)
            self.assertIn("/api/nodes/structured_extract/schema", docs.text)

            # Cross-site Host refused on /docs/nodes & /api/nodes/*/schema
            self.assertEqual(client.get("/docs/nodes", headers={"Host": "evil.com"}).status_code, 403)
            self.assertEqual(client.get("/api/nodes/if_branch/schema", headers={"Host": "evil.com"}).status_code, 403)

    def test_3_mcp_authoring_tools_version_diff_narrative_and_audit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(Path(tmp) / "mcp_auth.db")
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    with patch.dict(os.environ, {"FLOWFORGE_MCP_TOKEN": "author_tok_99"}):
                        hdr = {"Authorization": "Bearer author_tok_99"}

                        def mcp_call(name: str, arguments: dict) -> dict:
                            r = client.post(
                                "/mcp",
                                json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}},
                                headers=hdr,
                            )
                            self.assertEqual(r.status_code, 200)
                            res = r.json()["result"]
                            return {"isError": res["isError"], "data": json.loads(res["content"][0]["text"])}

                        # 1) list_nodes & get_node_schema
                        ln = mcp_call("list_nodes", {"category": "Logic"})
                        self.assertFalse(ln["isError"])
                        self.assertIn("guardrails", {n["type"] for n in ln["data"]["nodes"]})

                        ns = mcp_call("get_node_schema", {"node_type": "if_branch"})
                        self.assertFalse(ns["isError"])
                        self.assertIn("true", ns["data"]["output_ports"])

                        # 2) validate_workflow catches broken graph
                        vb = mcp_call("validate_workflow", {"workflow": {"nodes": [{"id": "a", "type": "no_such_node"}], "edges": [{"source": "a", "target": "zz"}]}})
                        self.assertFalse(vb["data"]["valid"])
                        self.assertEqual(len(vb["data"]["errors"]), 2)

                        # 3) create_workflow -> creates v1 + authoring audit entry
                        v1_wf = {
                            "id": "wf_ai_built",
                            "name": "AI Authored Flow",
                            "nodes": [
                                {"id": "a1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"amount": 100}'}},
                                {"id": "a2", "type": "set_fields", "name": "Double", "config": {"fields": '{"doubled": "{{ $json.amount * 2 }}"}', "keep_existing": True}},
                            ],
                            "edges": [{"id": "ae1", "source": "a1", "sourceHandle": "main", "target": "a2", "targetHandle": "main"}],
                        }
                        cr = mcp_call("create_workflow", v1_wf)
                        self.assertFalse(cr["isError"])
                        self.assertEqual(cr["data"]["version_num"], 1)
                        self.assertEqual(cr["data"]["audit"]["actor"], "mcp")

                        # 4) get_workflow
                        gw = mcp_call("get_workflow", {"workflow_id": "wf_ai_built"})
                        self.assertEqual(gw["data"]["name"], "AI Authored Flow")

                        # 5) update_workflow rejects invalid update without corrupting saved workflow
                        bad_upd = mcp_call(
                            "update_workflow",
                            {"workflow_id": "wf_ai_built", "nodes": [{"id": "a1", "type": "bogus_node"}], "edges": []},
                        )
                        self.assertTrue(bad_upd["isError"])
                        self.assertFalse(bad_upd["data"]["valid"])

                        # Valid update -> creates v2 + audit entry (adds simulated email node + edits a2)
                        v2_upd = mcp_call(
                            "update_workflow",
                            {
                                "workflow_id": "wf_ai_built",
                                "nodes": [
                                    {"id": "a1", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"amount": 100}'}},
                                    {"id": "a2", "type": "set_fields", "name": "Triple", "config": {"fields": '{"tripled": "{{ $json.amount * 3 }}"}', "keep_existing": True}},
                                    {"id": "a3", "type": "smtp_send", "name": "Email Result", "config": {"host": "unreachable.invalid", "to_addr": "ops@example.com", "subject": "Done", "body": "{{ $json.tripled }}"}},
                                ],
                                "edges": [
                                    {"id": "ae1", "source": "a1", "sourceHandle": "main", "target": "a2", "targetHandle": "main"},
                                    {"id": "ae2", "source": "a2", "sourceHandle": "main", "target": "a3", "targetHandle": "main"},
                                ],
                            },
                        )
                        self.assertFalse(v2_upd["isError"])
                        self.assertEqual(v2_upd["data"]["version_num"], 2)

                        # 6) diff_versions via MCP AND REST API
                        df = mcp_call("diff_versions", {"workflow_id": "wf_ai_built", "from_version": 1, "to_version": 2})
                        self.assertTrue(df["data"]["has_changes"])
                        self.assertEqual([n["id"] for n in df["data"]["nodes_added"]], ["a3"])
                        self.assertEqual([n["id"] for n in df["data"]["nodes_modified"]], ["a2"])
                        self.assertIn("fields", df["data"]["nodes_modified"][0]["config_changes"])
                        self.assertEqual(len(df["data"]["edges_added"]), 1)

                        api_df = client.get("/api/workflows/wf_ai_built/diff?from_version=1&to_version=2")
                        self.assertEqual(api_df.status_code, 200)
                        self.assertEqual(api_df.json()["nodes_added"][0]["id"], "a3")

                        # 7) lint_workflow via MCP
                        lt = mcp_call("lint_workflow", {"workflow_id": "wf_ai_built"})
                        self.assertFalse(lt["isError"])
                        self.assertIn("external_call_needs_error_handling", {i["rule"] for i in lt["data"]["issues"]})

                        # 8) simulate_run -> zero real SMTP sent, returns would_send + narrative!
                        sr = mcp_call("simulate_run", {"workflow_id": "wf_ai_built", "payload": {"amount": 250}})
                        self.assertFalse(sr["isError"])
                        self.assertTrue(sr["data"]["simulated"])
                        self.assertEqual(len(sr["data"]["would_send"]), 1)
                        self.assertEqual(sr["data"]["would_send"][0]["to"], "ops@example.com")
                        self.assertEqual(sr["data"]["would_send"][0]["body"], "750")
                        self.assertIn("SIMULATE MODE", sr["data"]["narrative"])

                        # 9) get_run -> node_results + narrative (also verify /api/executions/{id}/narrative)
                        ex_id = sr["data"]["execution_id"]
                        gr = mcp_call("get_run", {"execution_id": ex_id})
                        self.assertFalse(gr["isError"])
                        self.assertIn("a3", gr["data"]["node_results"])
                        self.assertIn("Email Result", gr["data"]["narrative"])

                        nar_api = client.get(f"/api/executions/{ex_id}/narrative")
                        self.assertEqual(nar_api.status_code, 200)
                        self.assertIn("Email Result", nar_api.json()["narrative"])

                        # 10) Authoring audit entries recorded for both create & update
                        aud = client.get("/api/authoring-audit?workflow_id=wf_ai_built").json()["entries"]
                        self.assertEqual(len(aud), 2)
                        self.assertEqual({a["action"] for a in aud}, {"create_workflow", "update_workflow"})
            finally:
                server.store = orig_store
                server.job_queue = orig_queue

    def test_4_u2_fail_safe_everywhere_u4_sample_payload_and_agents_md(self) -> None:
        # U2: Empty input to every Run Tool entry routes to warn/error, NEVER ok!
        for tname in ("mandate_check", "data_quality_monitor"):
            port_empty, _ = asyncio.run(execute_allowlisted_tool(tname, []))
            self.assertNotEqual(port_empty, "ok", f"Tool {tname} failed open on []!")
            port_blank, _ = asyncio.run(execute_allowlisted_tool(tname, [{}]))
            self.assertNotEqual(port_blank, "ok", f"Tool {tname} failed open on [{{}}]!")

        # U2: Empty input to guardrails and RAG citation verifier fails safe!
        self.assertEqual(inspect_guardrails("")["port"], "flag")
        ok_cit, _ = verify_citations("", [])
        self.assertFalse(ok_cit)

        # U2: unchecked_empty lint rule flags IF routing false downstream without exists check
        if_wf = {
            "id": "wf_unchecked",
            "name": "Unchecked IF",
            "nodes": [
                {"id": "n1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                {"id": "n2", "type": "if_branch", "name": "Threshold", "config": {"left": "{{ $json.amount }}", "operator": "gt", "right": "1000"}},
                {"id": "n3", "type": "no_op", "name": "AutoApprove", "config": {}},
            ],
            "edges": [
                {"source": "n1", "sourceHandle": "main", "target": "n2"},
                {"source": "n2", "sourceHandle": "false", "target": "n3"},
            ],
        }
        self.assertIn("unchecked_empty", {i["rule"] for i in lint_workflow(if_wf)["issues"]})

        # U4: Manual run with no payload uses webhook trigger's sample_payload; "Run with…" replays past run's payload!
        with tempfile.TemporaryDirectory() as tmp:
            orig_store = server.store
            server.store = Store(Path(tmp) / "u4.db")
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    # Manual run with empty {} body uses wf_webhook_triage sample_payload (amount=4250 -> manager_approval)
                    r_sample = client.post("/api/workflows/wf_webhook_triage/run", json={}).json()
                    self.assertEqual(r_sample["status"], "success")
                    self.assertEqual(r_sample["node_results"]["w1"]["outputs"]["main"][0]["invoice_id"], "INV-2026-089")
                    self.assertEqual(r_sample["node_results"]["w3"]["outputs"]["main"][0]["queue"], "manager_approval")

                    # Run with custom payload, then "Run with…" from_execution_id!
                    r_custom = client.post(
                        "/api/workflows/wf_webhook_triage/run",
                        json={"payload": {"invoice_id": "HIST-77", "amount": 200}},
                    ).json()
                    r_with = client.post(
                        "/api/workflows/wf_webhook_triage/run",
                        json={"from_execution_id": r_custom["id"]},
                    ).json()
                    self.assertEqual(r_with["node_results"]["w1"]["outputs"]["main"][0]["invoice_id"], "HIST-77")
                    self.assertEqual(r_with["node_results"]["w4"]["outputs"]["main"][0]["queue"], "auto_approved")
            finally:
                server.store = orig_store

        # AGENTS.md & Studio Version Diff UI present
        agents_txt = (ROOT / "AGENTS.md").read_text(encoding="utf-8")
        self.assertIn("Never route AI output", agents_txt)
        self.assertIn("get_node_schema", agents_txt)
        html_txt = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
        self.assertIn("version-diff-box", html_txt)
        self.assertIn("renderVersionDiff", html_txt)


if __name__ == "__main__":
    unittest.main()
