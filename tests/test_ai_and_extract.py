"""A1 (Unified Model Layer + Token/Cost Telemetry), A2 (Checked Structured Extraction), and Impact Log tests."""

from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from tests.test_helpers import local_test_client

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import server  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.extract import parse_number, verify_extraction  # noqa: E402
from flowforge.llm import call_llm_unified  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402


def _mock_httpx_resp(payload: dict) -> MagicMock:
    m = MagicMock()
    m.raise_for_status = MagicMock()
    m.json = MagicMock(return_value=payload)
    return m


class TestAIUnifiedLayerAndCheckedExtract(unittest.TestCase):
    def test_a1_unified_model_layer_ollama_gemini_anthropic_telemetry(self) -> None:
        # Missing key on paid provider gives clear error
        with self.assertRaises(ValueError):
            asyncio.run(call_llm_unified(provider="gemini", model="gemini-2.5-flash", user_prompt="hi", api_key=""))

        # Ollama local: works with NO API key and $0.00 cost
        ollama_payload = {"message": {"content": "Local summary OK"}, "prompt_eval_count": 40, "eval_count": 12}
        with patch("httpx.AsyncClient.post", new=AsyncMock(return_value=_mock_httpx_resp(ollama_payload))):
            r = asyncio.run(call_llm_unified(provider="ollama", model="llama3.2", user_prompt="hi"))
        self.assertEqual(r["text"], "Local summary OK")
        self.assertEqual(r["usage"]["total_tokens"], 52)
        self.assertEqual(r["usage"]["cost_usd"], 0.0)

        # Gemini: tracks usageMetadata & positive cost estimate
        gem_payload = {
            "candidates": [{"content": {"parts": [{"text": "Gemini reply"}]}}],
            "usageMetadata": {"promptTokenCount": 1000, "candidatesTokenCount": 500},
        }
        with patch("httpx.AsyncClient.post", new=AsyncMock(return_value=_mock_httpx_resp(gem_payload))):
            rg = asyncio.run(call_llm_unified(provider="gemini", model="gemini-2.5-flash", user_prompt="hi", api_key="k"))
        self.assertEqual(rg["text"], "Gemini reply")
        self.assertEqual(rg["usage"]["total_tokens"], 1500)
        self.assertGreater(rg["usage"]["cost_usd"], 0.0)

        # Anthropic: tracks input_tokens / output_tokens & cost
        anth_payload = {
            "content": [{"type": "text", "text": "Claude reply"}],
            "usage": {"input_tokens": 2000, "output_tokens": 1000},
        }
        with patch("httpx.AsyncClient.post", new=AsyncMock(return_value=_mock_httpx_resp(anth_payload))):
            ra = asyncio.run(call_llm_unified(provider="anthropic", model="claude-3-5-sonnet", user_prompt="hi", api_key="k"))
        self.assertEqual(ra["text"], "Claude reply")
        self.assertEqual(ra["usage"]["total_tokens"], 3000)
        self.assertGreater(ra["usage"]["cost_usd"], 0.0)

    def test_a2_deterministic_verification_currency_quotes_and_arithmetic(self) -> None:
        self.assertEqual(parse_number("R1,250,000.00"), 1250000.0)
        self.assertEqual(parse_number("ZAR 18 750.50"), 18750.5)

        src = "Supplier: Acme Logistics\nSubtotal: R1,250,000.00\nVAT (15%): R187,500.00\nTotal Due: R1,437,500.00"
        schema = [
            {"name": "supplier", "type": "string", "required": True},
            {"name": "subtotal", "type": "number", "required": True},
            {"name": "vat", "type": "number", "required": True},
            {"name": "total", "type": "number", "required": True},
        ]
        rules = ["subtotal + vat == total", "subtotal * 0.15 == vat"]
        good_fields = {"supplier": "Acme Logistics", "subtotal": "R1,250,000.00", "vat": 187500, "total": 1437500}
        good_quotes = {
            "supplier": "Supplier: Acme Logistics",
            "subtotal": "Subtotal: R1,250,000.00",
            "vat": "VAT (15%): R187,500.00",
            "total": "Total Due: R1,437,500.00",
        }

        ok = verify_extraction(src, good_fields, good_quotes, schema, rules)
        self.assertTrue(ok["passed"])
        self.assertEqual(ok["port"], "auto")
        self.assertEqual(ok["fields"]["subtotal"], 1250000.0)

        # Arithmetic mismatch -> review
        bad_math = verify_extraction(src, {**good_fields, "total": 1400000}, good_quotes, schema, rules)
        self.assertFalse(bad_math["passed"])
        self.assertEqual(bad_math["port"], "review")
        self.assertTrue(any("Arithmetic rule failed" in r for r in bad_math["reasons"]))

        # Hallucinated quote not in source -> review
        bad_quote = verify_extraction(src, good_fields, {**good_quotes, "supplier": "Supplier: Fake Corp"}, schema, rules)
        self.assertFalse(bad_quote["passed"])
        self.assertEqual(bad_quote["port"], "review")
        self.assertTrue(any("not found verbatim" in r for r in bad_quote["reasons"]))

    def test_a2_structured_extract_auto_retries_once_on_validation_failure(self) -> None:
        src = "Subtotal: R100.00 | VAT: R15.00 | Total: R115.00"
        attempt1 = {
            "text": json.dumps({
                "fields": {"subtotal": 100, "vat": 15, "total": 120},
                "quotes": {"subtotal": "Subtotal: R100.00", "vat": "VAT: R15.00", "total": "Total: R115.00"},
            }),
            "provider": "ollama",
            "model": "llama3.2",
            "usage": {"provider": "ollama", "model": "llama3.2", "prompt_tokens": 50, "completion_tokens": 30, "total_tokens": 80, "cost_usd": 0.0, "latency_ms": 10.0},
        }
        attempt2 = {
            "text": json.dumps({
                "fields": {"subtotal": 100, "vat": 15, "total": 115},
                "quotes": {"subtotal": "Subtotal: R100.00", "vat": "VAT: R15.00", "total": "Total: R115.00"},
            }),
            "provider": "ollama",
            "model": "llama3.2",
            "usage": {"provider": "ollama", "model": "llama3.2", "prompt_tokens": 70, "completion_tokens": 30, "total_tokens": 100, "cost_usd": 0.0, "latency_ms": 12.0},
        }
        wf = {
            "id": "wf_retry_ext",
            "name": "Retry Extract",
            "nodes": [
                {"id": "t", "type": "manual_trigger", "name": "Doc", "config": {"payload": json.dumps({"text": src})}},
                {
                    "id": "e",
                    "type": "structured_extract",
                    "name": "Extract",
                    "config": {
                        "provider": "ollama",
                        "model": "llama3.2",
                        "text_source": "{{ $json.text }}",
                        "schema_fields": '[{"name": "subtotal", "type": "number", "required": true}, {"name": "vat", "type": "number", "required": true}, {"name": "total", "type": "number", "required": true}]',
                        "arithmetic_rules": "subtotal + vat == total",
                        "retry_on_invalid": True,
                    },
                },
            ],
            "edges": [{"id": "e1", "source": "t", "sourceHandle": "main", "target": "e"}],
        }
        mock_fn = AsyncMock(side_effect=[attempt1, attempt2])
        with patch("flowforge.nodes.call_llm_unified", new=mock_fn):
            rec = asyncio.run(run_workflow(wf, {}))
        self.assertEqual(rec["status"], "success")
        self.assertEqual(mock_fn.await_count, 2)
        # Second prompt included validation feedback!
        second_prompt = mock_fn.await_args_list[1].kwargs["user_prompt"]
        self.assertIn("Previous extraction failed validation", second_prompt)
        auto_out = rec["node_results"]["e"]["outputs"]["auto"][0]
        self.assertTrue(auto_out["checks_passed"])
        self.assertEqual(auto_out["extraction_attempts"], 2)
        self.assertEqual(auto_out["llm_usage"]["total_tokens"], 180)

    def test_a2_seeded_workflow_and_impact_log_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "a2_impact.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    ex = client.post("/api/workflows/wf_invoice_extract_verify/run", json={}).json()
                    self.assertEqual(ex["status"], "success")
                    self.assertEqual(ex["node_results"]["ex3"]["status"], "success")
                    self.assertEqual(ex["node_results"]["ex4"]["status"], "skipped")
                    out = ex["node_results"]["ex3"]["outputs"]["main"][0]
                    self.assertEqual(out["posting_status"], "AUTO_POSTED")
                    self.assertEqual(out["verified_total_zar"], 1437500.0)

                    impact = client.get("/api/impact").json()
                    self.assertEqual(impact["totals"]["runs"], 1)
                    self.assertEqual(impact["totals"]["hours_saved"], 0.25)
            finally:
                server.store = orig_store
                server.job_queue = orig_queue


if __name__ == "__main__":
    unittest.main()
