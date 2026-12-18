"""B2 (15 Core Data Transforms), B3 (SMTP & Read-Only DB Query), and B4 (Credential Test + OAuth2 PKCE) tests."""

from __future__ import annotations

import asyncio
import io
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
from flowforge.binary import cleanup_execution_binaries, save_binary  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402
from flowforge.transforms import execute_transform_node  # noqa: E402


class TestTransformsAndIntegrationsB2B3B4(unittest.TestCase):
    def test_b2_aggregate_summarize_sort_limit_dedupe_rename(self) -> None:
        rows = [
            {"id": "1", "vendor": "Transnet", "amount": 100},
            {"id": "1", "vendor": "Transnet", "amount": 100},
            {"id": "2", "vendor": "Transnet", "amount": 300},
            {"id": "3", "vendor": "Sasol", "amount": 250},
        ]
        deduped = execute_transform_node({"type": "remove_duplicates", "config": {"fields": "id"}}, rows, {}, {})["main"]
        self.assertEqual(len(deduped), 3)

        summ = execute_transform_node({"type": "summarize", "config": {"group_by": "vendor", "value_field": "amount"}}, deduped, {}, {})["main"]
        by_v = {r["vendor"]: r for r in summ}
        self.assertEqual(by_v["Transnet"]["sum"], 400.0)
        self.assertEqual(by_v["Transnet"]["avg"], 200.0)
        self.assertEqual(by_v["Sasol"]["count"], 1)

        sorted_rows = execute_transform_node({"type": "sort_items", "config": {"field": "sum", "order": "desc"}}, summ, {}, {})["main"]
        self.assertEqual(sorted_rows[0]["vendor"], "Transnet")

        limited = execute_transform_node({"type": "limit_items", "config": {"limit": 1, "offset": 0}}, sorted_rows, {}, {})["main"]
        self.assertEqual(len(limited), 1)

        renamed = execute_transform_node({"type": "rename_keys", "config": {"mapping": '{"vendor": "supplier"}'}}, limited, {}, {})["main"]
        self.assertEqual(renamed[0]["supplier"], "Transnet")

        agg = execute_transform_node({"type": "aggregate", "config": {"output_field": "vendors", "extract_field": "vendor"}}, deduped, {}, {})["main"]
        self.assertEqual(agg[0]["count"], 3)

    def test_b2_date_crypto_html_xml_markdown_image_noop_stop(self) -> None:
        # Date & Time
        dt_add = execute_transform_node(
            {"type": "date_time", "config": {"operation": "add", "date_expr": "2026-01-10", "days": 5, "format": "YYYY-MM-DD", "output_field": "due"}},
            [{}], {}, {},
        )["main"][0]["due"]
        self.assertEqual(dt_add, "2026-01-15")

        # Crypto / Hash
        h = execute_transform_node(
            {"type": "crypto_hash", "config": {"operation": "sha256", "value": "hello", "output_field": "sha"}},
            [{}], {}, {},
        )["main"][0]["sha"]
        self.assertEqual(len(h), 64)
        b64 = execute_transform_node(
            {"type": "crypto_hash", "config": {"operation": "base64_encode", "value": "flowforge", "output_field": "b64"}},
            [{}], {}, {},
        )["main"][0]["b64"]
        dec = execute_transform_node(
            {"type": "crypto_hash", "config": {"operation": "base64_decode", "value": b64, "output_field": "plain"}},
            [{}], {}, {},
        )["main"][0]["plain"]
        self.assertEqual(dec, "flowforge")

        # HTML Extract
        html_doc = '<div><h1 class="title">Report</h1><a href="https://example.com">Link</a><span class="price">R500</span></div>'
        ex_h = execute_transform_node(
            {"type": "html_extract", "config": {"html": "{{ $json.html }}", "selector": ".price", "output_field": "prices"}},
            [{"html": html_doc}], {}, {},
        )["main"][0]["prices"]
        self.assertEqual(ex_h, ["R500"])
        ex_href = execute_transform_node(
            {"type": "html_extract", "config": {"html": "{{ $json.html }}", "selector": "a", "attribute": "href", "output_field": "links"}},
            [{"html": html_doc}], {}, {},
        )["main"][0]["links"]
        self.assertEqual(ex_href, ["https://example.com"])

        # XML <-> JSON
        xml_out = execute_transform_node(
            {"type": "xml_json", "config": {"mode": "xml_to_json", "source": "<inv id='1'><total>500</total></inv>"}},
            [{}], {}, {},
        )["main"][0]
        self.assertEqual(xml_out["inv"]["total"], "500")
        back_xml = execute_transform_node(
            {"type": "xml_json", "config": {"mode": "json_to_xml", "root_tag": "order"}},
            [{"sku": "A1", "qty": 3}], {}, {},
        )["main"][0]["xml"]
        self.assertIn("<sku>A1</sku>", back_xml)

        # Markdown <-> HTML
        ht = execute_transform_node(
            {"type": "markdown_html", "config": {"mode": "markdown_to_html", "source": "# Title\n- **Bold** item", "output_field": "html"}},
            [{}], {}, {},
        )["main"][0]["html"]
        self.assertIn("<h1>Title</h1>", ht)
        self.assertIn("<strong>Bold</strong>", ht)
        md = execute_transform_node(
            {"type": "markdown_html", "config": {"mode": "html_to_markdown", "source": ht, "output_field": "md"}},
            [{}], {}, {},
        )["main"][0]["md"]
        self.assertIn("# Title", md)

        # Edit Image (Pillow)
        from PIL import Image

        img = Image.new("RGB", (100, 80), color=(245, 158, 11))
        bio = io.BytesIO()
        img.save(bio, format="PNG")
        bmeta = save_binary("ex_test_img", bio.getvalue(), "logo.png", "image/png")
        resized = execute_transform_node(
            {"type": "edit_image", "config": {"operation": "resize", "width": 50, "height": 40, "format": "JPEG"}},
            [{"binary": {"data": bmeta}}], {}, {}, execution_id="ex_test_img",
        )["main"][0]
        self.assertEqual((resized["width"], resized["height"], resized["image_format"]), (50, 40, "JPEG"))
        cleanup_execution_binaries(["ex_test_img"])

        # No-Op & Stop-and-Error
        self.assertEqual(execute_transform_node({"type": "no_op", "config": {}}, [{"k": 1}], {}, {})["main"], [{"k": 1}])
        with self.assertRaises(RuntimeError):
            execute_transform_node({"type": "stop_and_error", "config": {"message": "Guard tripped!"}}, [{}], {}, {})

    def test_b2_seeded_reconcile_workflow_and_b3_readonly_db_plus_smtp(self) -> None:
        # Read-only DB guard blocks DROP/INSERT
        wf_ro = {
            "id": "wf_ro",
            "name": "RO Guard",
            "nodes": [
                {"id": "t", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                {"id": "d", "type": "db_query", "name": "RO Drop", "config": {"connection_url": "_ro_test.db", "read_only": True, "query": "DROP TABLE users"}},
            ],
            "edges": [{"id": "e1", "source": "t", "sourceHandle": "main", "target": "d"}],
        }
        r_ro = asyncio.run(run_workflow(wf_ro, {}))
        self.assertEqual(r_ro["status"], "error")
        self.assertIn("read_only", r_ro["node_results"]["d"]["error"])

        # Mocked SMTP Send
        wf_mail = {
            "id": "wf_mail",
            "name": "Mail",
            "nodes": [
                {"id": "t", "type": "manual_trigger", "name": "Start", "config": {"payload": '{"email": "ops@example.com", "message": "Pack ready"}'}},
                {"id": "m", "type": "smtp_send", "name": "Send", "config": {"host": "localhost", "port": 1025, "use_tls": False, "to_addr": "{{ $json.email }}", "subject": "Ready", "body": "{{ $json.message }}"}},
            ],
            "edges": [{"id": "e1", "source": "t", "sourceHandle": "main", "target": "m"}],
        }
        with patch("flowforge.integrations._send_smtp_sync") as mock_smtp:
            rm = asyncio.run(run_workflow(wf_mail, {}))
        self.assertEqual(rm["status"], "success")
        self.assertEqual(mock_smtp.call_count, 1)
        self.assertTrue(rm["node_results"]["m"]["outputs"]["main"][0]["email_sent"])

        # Seeded B2 Compare Datasets + Summarize + Hash + B4 Cred Test + OAuth2 PKCE
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "b2b4.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    ex = client.post("/api/workflows/wf_reconcile_and_summarize/run", json={}).json()
                    self.assertEqual(ex["status"], "success")
                    self.assertEqual(ex["node_results"]["rc3"]["outputs"]["main"][0]["sum"], 5000.0)
                    self.assertEqual(len(ex["node_results"]["rc4"]["outputs"]["main"][0]["audit_sha256"]), 64)
                    self.assertEqual(ex["node_results"]["rc5"]["outputs"]["main"][0]["recon_status"], "MISMATCH")

                    # B4: Credential test endpoint
                    c_ok = client.post("/api/credentials", json={"name": "MyBearer", "kind": "bearer", "data": {"token": "abc"}}).json()
                    self.assertTrue(client.post(f"/api/credentials/{c_ok['id']}/test", json={}).json()["ok"])
                    c_bad = client.post("/api/credentials", json={"name": "EmptyBearer", "kind": "bearer", "data": {"token": ""}}).json()
                    self.assertFalse(client.post(f"/api/credentials/{c_bad['id']}/test", json={}).json()["ok"])

                    # B4: OAuth2 PKCE start + callback exchange
                    c_oa = client.post(
                        "/api/credentials",
                        json={
                            "name": "MSGraph",
                            "kind": "oauth2",
                            "data": {
                                "auth_url": "https://login.example.com/authorize",
                                "token_url": "https://login.example.com/token",
                                "client_id": "cid-123",
                                "scope": "Mail.Read offline_access",
                            },
                        },
                    ).json()
                    start = client.get(f"/oauth/start/{c_oa['id']}").json()
                    self.assertIn("code_challenge_method=S256", start["authorize_url"])
                    mock_tok_resp = MagicMock()
                    mock_tok_resp.raise_for_status = MagicMock()
                    mock_tok_resp.json = MagicMock(return_value={"access_token": "acc_pkce_99", "refresh_token": "ref_pkce_77", "expires_in": 3600})
                    with patch("httpx.AsyncClient.post", new=AsyncMock(return_value=mock_tok_resp)):
                        cb = client.get(f"/oauth/callback?code=authcode1&state={start['state']}")
                    self.assertEqual(cb.status_code, 200)
                    self.assertIn("OAuth2 Connected", cb.text)
                    stored = server.store.get_credential(c_oa["id"])
                    self.assertEqual(stored["data"]["access_token"], "acc_pkce_99")
                    self.assertEqual(stored["data"]["refresh_token"], "ref_pkce_77")
            finally:
                server.store = orig_store
                server.job_queue = orig_queue


if __name__ == "__main__":
    unittest.main()
