"""Tests for Part 4 Regulated Finance Core: Business Calendar (SA Holidays), Reconciliation + Ageing, Number-Check, Evidence Pack Zip & Policy-as-Code."""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import io
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import server  # noqa: E402
from flowforge.calendar_sa import add_business_days, preview_next_run_dates, sa_public_holidays  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.finance import check_numbers_against_table  # noqa: E402
from flowforge.policy import evaluate_policies  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402
from tests.test_helpers import local_test_client  # noqa: E402


class TestRegulatedFinancePart4(unittest.TestCase):
    def test_p4_1_business_calendar_sa_holidays_and_preview_api(self) -> None:
        hols_2026 = sa_public_holidays(2026)
        self.assertIn(datetime.date(2026, 1, 1), hols_2026)   # New Year's Day
        self.assertIn(datetime.date(2026, 4, 3), hols_2026)   # Good Friday
        self.assertIn(datetime.date(2026, 4, 6), hols_2026)   # Family Day
        self.assertIn(datetime.date(2026, 8, 10), hols_2026)  # Women's Day (Sun Aug 9 -> observed Mon Aug 10)

        # Jan 2026: Jan 1 holiday, Jan 2 BD1, Jan 3-4 weekend, Jan 5 BD2, Jan 6 BD3
        dates = preview_next_run_dates("business day 3 of each month", start_date=datetime.date(2026, 1, 1), count=12)
        self.assertEqual(len(dates), 12)
        self.assertEqual(dates[0], "2026-01-06")

        # Firm extra closure on Jan 5 pushes BD3 to Jan 7!
        dates_closure = preview_next_run_dates(
            "business day 3 of each month",
            start_date=datetime.date(2026, 1, 1),
            count=2,
            extra_closures=["2026-01-05"],
        )
        self.assertEqual(dates_closure[0], "2026-01-07")

        # T+2 across Easter weekend 2026 (Thu Apr 2 -> skip Good Fri Apr 3, Sat/Sun, Family Day Apr 6 -> Tue Apr 7 T+1 -> Wed Apr 8 T+2)
        self.assertEqual(add_business_days(datetime.date(2026, 4, 2), 2), datetime.date(2026, 4, 8))

        # Last business day of the quarter
        q_dates = preview_next_run_dates("last business day of the quarter", start_date=datetime.date(2026, 1, 1), count=4)
        self.assertEqual(q_dates, ["2026-03-31", "2026-06-30", "2026-09-30", "2026-12-31"])

        # Preview API endpoint + Host guard
        with local_test_client() as client:
            r = client.get("/api/schedule/preview?expr=business+day+3+of+each+month&start_date=2026-01-01&count=12")
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json()["count"], 12)
            self.assertEqual(r.json()["dates"][0], "2026-01-06")
            self.assertEqual(client.get("/api/schedule/preview?expr=T%2B2", headers={"Host": "evil.com"}).status_code, 403)

    def test_p4_2_reconcile_datasets_tolerances_and_sqlite_break_ageing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "recon.db")
            wf = {
                "id": "wf_recon_p4",
                "name": "Custodian Recon",
                "nodes": [
                    {"id": "r1", "type": "manual_trigger", "name": "In", "config": {"payload": "{}"}},
                    {
                        "id": "r2",
                        "type": "reconcile_datasets",
                        "name": "Reconcile",
                        "config": {
                            "key_field": "isin",
                            "tolerances": '{"market_value": {"abs": 1.0, "rel": 0.001}}',
                            "escalate_after_days": 5,
                            "recon_scope": "fund_a_custodian",
                        },
                    },
                ],
                "edges": [{"id": "e1", "source": "r1", "sourceHandle": "main", "target": "r2"}],
            }
            payload = {
                "internal": [
                    {"isin": "ZAE001", "qty": 100, "market_value": 50000.0},
                    {"isin": "ZAE002", "qty": 200, "market_value": 80000.0},
                    {"isin": "ZAE003", "qty": 50, "market_value": 10000.0},
                ],
                "custodian": [
                    {"isin": "ZAE001", "qty": 100, "market_value": 50000.5},  # within abs=1.0 tolerance -> matched!
                    {"isin": "ZAE002", "qty": 200, "market_value": 82500.0},  # break!
                    {"isin": "ZAE004", "qty": 10, "market_value": 2000.0},    # unmatched_b
                ],
            }
            res1 = asyncio.run(run_workflow(wf, {}, trigger_payload=payload, store=store))
            outs1 = res1["node_results"]["r2"]["outputs"]
            self.assertEqual([x["isin"] for x in outs1["matched"]], ["ZAE001"])
            self.assertEqual([x["isin"] for x in outs1["breaks"]], ["ZAE002"])
            self.assertEqual([x["isin"] for x in outs1["unmatched_a"]], ["ZAE003"])
            self.assertEqual([x["isin"] for x in outs1["unmatched_b"]], ["ZAE004"])
            self.assertEqual(outs1["escalated"], [])

            # Backdate ZAE002 break by 6 days in SQLite -> run 2 escalates it!
            old_ts = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=6)).isoformat(timespec="seconds")
            with store._conn() as conn:
                conn.execute("UPDATE recon_breaks SET first_seen_at = ? WHERE break_key = 'ZAE002'", (old_ts,))

            res2 = asyncio.run(run_workflow(wf, {}, trigger_payload=payload, store=store))
            outs2 = res2["node_results"]["r2"]["outputs"]
            self.assertEqual([x["isin"] for x in outs2["escalated"]], ["ZAE002"])
            self.assertGreaterEqual(outs2["escalated"][0]["age_days"], 6)

            # Resolve ZAE002 -> run 3 marks break resolved!
            payload_fixed = {
                "internal": [{"isin": "ZAE002", "qty": 200, "market_value": 82500.0}],
                "custodian": [{"isin": "ZAE002", "qty": 200, "market_value": 82500.0}],
            }
            res3 = asyncio.run(run_workflow(wf, {}, trigger_payload=payload_fixed, store=store))
            self.assertEqual([x["isin"] for x in res3["node_results"]["r2"]["outputs"]["matched"]], ["ZAE002"])
            open_breaks = {b["break_key"] for b in store.list_recon_breaks("fund_a_custodian", status="open")}
            self.assertNotIn("ZAE002", open_breaks)

            # Fail-safe: empty input routes to breaks, never matched
            res_empty = asyncio.run(run_workflow(wf, {}, trigger_payload={"internal": [], "custodian": []}, store=store))
            self.assertEqual(len(res_empty["node_results"]["r2"]["outputs"]["matched"]), 0)
            self.assertEqual(len(res_empty["node_results"]["r2"]["outputs"]["breaks"]), 1)

    def test_p4_3_number_check_node_auto_and_review(self) -> None:
        table = [{"fund": "Balanced", "return_pct": 12.4, "nav": 124500000, "fee_bps": 45}]
        good = check_numbers_against_table(
            "In Q4 2026 the Balanced Fund returned 12.4% on NAV of R124,500,000 with a 45 bps fee.",
            table,
        )
        self.assertTrue(good["passed"], good)
        self.assertEqual(len(good["verified_figures"]), 3)

        bad = check_numbers_against_table("The fund returned 18.9% on NAV of R200,000,000.", table)
        self.assertFalse(bad["passed"])
        self.assertEqual(len(bad["unmatched_figures"]), 2)

        # Fail-safe on empty text or empty table
        self.assertFalse(check_numbers_against_table("", table)["passed"])
        self.assertFalse(check_numbers_against_table("Return was 12.4%.", [])["passed"])

        # End-to-end node routing
        wf = {
            "id": "wf_numchk",
            "name": "Number Check Flow",
            "nodes": [
                {"id": "n1", "type": "manual_trigger", "name": "In", "config": {"payload": "{}"}},
                {"id": "n2", "type": "number_check", "name": "Verify Commentary", "config": {}},
            ],
            "edges": [{"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2"}],
        }
        res = asyncio.run(
            run_workflow(
                wf,
                {},
                trigger_payload=[
                    {"commentary": "NAV is R124,500,000 and return 12.4%.", "metrics": table},
                    {"commentary": "NAV jumped to R999,000,000!", "metrics": table},
                ],
            )
        )
        self.assertEqual(len(res["node_results"]["n2"]["outputs"]["auto"]), 1)
        self.assertEqual(len(res["node_results"]["n2"]["outputs"]["review"]), 1)

    def test_p4_4_auditor_evidence_pack_zip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "ev.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    # Run payment approval workflow -> approve with comment -> download evidence pack zip!
                    r1 = client.post("/api/workflows/wf_payment_approval/run", json={}).json()
                    ex_id = r1["id"]
                    tok = server.store.list_waits(status="pending")[0]["token"]
                    client.post(f"/approve/{ex_id}/{tok}", json={"approver": "CFO Jane", "decision": "approved", "comment": "Invoice matched PO"})

                    zresp = client.get(f"/api/executions/{ex_id}/evidence-pack")
                    self.assertEqual(zresp.status_code, 200)
                    self.assertEqual(zresp.headers["content-type"], "application/zip")

                    # Host guard enforced on evidence-pack
                    self.assertEqual(client.get(f"/api/executions/{ex_id}/evidence-pack", headers={"Host": "evil.com"}).status_code, 403)

                    with zipfile.ZipFile(io.BytesIO(zresp.content), "r") as zf:
                        names = set(zf.namelist())
                        expected_files = {
                            "manifest.json",
                            "inputs_outputs.json",
                            "node_results.json",
                            "approvals.json",
                            "audit_chain_verification.json",
                            "workflow_version.json",
                            "run_narrative.txt",
                        }
                        self.assertEqual(names, expected_files)
                        manifest = json.loads(zf.read("manifest.json"))
                        self.assertTrue(manifest["audit_chain_valid"])
                        for fname, sha in manifest["files_sha256"].items():
                            self.assertEqual(hashlib.sha256(zf.read(fname)).hexdigest(), sha)
                        approvals = json.loads(zf.read("approvals.json"))
                        self.assertEqual(approvals["approvals"][0]["votes"][0]["approver"], "CFO Jane")
                        self.assertEqual(approvals["approvals"][0]["votes"][0]["comment"], "Invoice matched PO")
                        narrative = zf.read("run_narrative.txt").decode("utf-8")
                        self.assertIn("CFO Jane", narrative)
            finally:
                server.store = orig_store
                server.job_queue = orig_queue

    def test_p4_5_policy_as_code_enforcement_and_time_bound_exceptions(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orig_store = server.store
            server.store = Store(Path(tmp) / "pol.db")
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    # 1) AI -> SMTP with no approval/check gate -> blocked 422 on save!
                    unsafe_ai_wf = {
                        "id": "wf_unsafe_ai",
                        "name": "Unsafe AI Email",
                        "nodes": [
                            {"id": "a1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                            {"id": "a2", "type": "ai_llm", "name": "Draft", "config": {"provider": "ollama", "model": "llama3.2", "prompt": "hi"}},
                            {"id": "a3", "type": "smtp_send", "name": "Send", "config": {"host": "localhost", "to_addr": "ext@client.com", "body": "{{ $json.llm_response }}"}},
                        ],
                        "edges": [
                            {"source": "a1", "sourceHandle": "main", "target": "a2"},
                            {"source": "a2", "sourceHandle": "main", "target": "a3"},
                        ],
                    }
                    r_blk = client.post("/api/workflows", json=unsafe_ai_wf)
                    self.assertEqual(r_blk.status_code, 422)
                    self.assertIn("require_approval_or_check_for_ai_outbound", json.dumps(r_blk.json()))

                    # 2) Expired exception STILL blocked 422!
                    expired_wf = {
                        **unsafe_ai_wf,
                        "settings": {
                            "policy_exceptions": [
                                {"rule": "require_approval_or_check_for_ai_outbound", "workflow_id": "wf_unsafe_ai", "expires_at": "2020-01-01T00:00:00Z"}
                            ]
                        },
                    }
                    self.assertEqual(client.post("/api/workflows", json=expired_wf).status_code, 422)

                    # 3) Active time-bound exception allows save (200)!
                    exempt_wf = {
                        **unsafe_ai_wf,
                        "settings": {
                            "policy_exceptions": [
                                {"rule": "require_approval_or_check_for_ai_outbound", "workflow_id": "wf_unsafe_ai", "expires_at": "2099-01-01T00:00:00Z", "reason": "Internal sandbox"}
                            ]
                        },
                    }
                    self.assertEqual(client.post("/api/workflows", json=exempt_wf).status_code, 200)

                    # 4) Custom strict policies.toml tests guardrails-before-LLM, host allowlist, and public webhook justification
                    strict_toml = Path(tmp) / "strict_policies.toml"
                    strict_toml.write_text(
                        "[rules]\n"
                        "no_plaintext_secrets = true\n"
                        "require_approval_or_check_for_ai_outbound = true\n"
                        "require_guardrails_before_llm = true\n"
                        "public_webhook_requires_justification = true\n"
                        'allowed_external_hosts = ["api.sarb.co.za"]\n',
                        encoding="utf-8",
                    )
                    strict_wf = {
                        "id": "wf_strict_test",
                        "nodes": [
                            {"id": "w1", "type": "webhook_trigger", "name": "Hook", "config": {"public": True}},
                            {"id": "w2", "type": "http_request", "name": "Fetch", "config": {"url": "https://unapproved.example/data"}},
                            {"id": "w3", "type": "ai_llm", "name": "LLM", "config": {"provider": "ollama", "model": "llama3.2", "api_key": "sk-1234567890abcdef123456"}},
                        ],
                        "edges": [
                            {"source": "w1", "sourceHandle": "main", "target": "w2"},
                            {"source": "w2", "sourceHandle": "main", "target": "w3"},
                        ],
                    }
                    viols = evaluate_policies(strict_wf, toml_path=strict_toml)
                    vrules = {v["rule"] for v in viols}
                    self.assertEqual(
                        vrules,
                        {"no_plaintext_secrets", "require_guardrails_before_llm", "allowed_external_hosts", "public_webhook_requires_justification"},
                    )
            finally:
                server.store = orig_store


if __name__ == "__main__":
    unittest.main()
