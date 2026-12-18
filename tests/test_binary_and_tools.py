"""E7 (Binary Data: PDF/XLSX/DOCX/CSV/Zip + Multipart Webhook + Cleanup) & T1 (Run Tool Allowlist) tests."""

from __future__ import annotations

import asyncio
import io
import sys
import tempfile
import time
import unittest
from pathlib import Path

from tests.test_helpers import local_test_client

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import server  # noqa: E402
from flowforge.binary import BINARY_DIR, resolve_binary_ref, save_binary  # noqa: E402
from flowforge.engine import run_workflow  # noqa: E402
from flowforge.queue import JobQueue  # noqa: E402
from flowforge.seed import seed_if_empty  # noqa: E402
from flowforge.storage import Store  # noqa: E402
from flowforge.tools import execute_allowlisted_tool  # noqa: E402


def _make_minimal_pdf(text: str) -> bytes:
    """Build a valid single-page PDF 1.4 containing `text` with zero external PDF writer deps."""
    safe = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
    stream = f"BT /F1 14 Tf 50 720 Td ({safe}) Tj ET".encode("latin-1")
    objs = [
        b"1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n",
        b"2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n",
        b"3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >> endobj\n",
        b"4 0 obj << /Length " + str(len(stream)).encode() + b" >> stream\n" + stream + b"\nendstream endobj\n",
        b"5 0 obj << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> endobj\n",
    ]
    buf = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for obj in objs:
        offsets.append(len(buf))
        buf.extend(obj)
    xref_pos = len(buf)
    buf.extend(f"xref\n0 {len(offsets)}\n".encode())
    buf.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        buf.extend(f"{off:010d} 00000 n \n".encode())
    buf.extend(f"trailer << /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode())
    return bytes(buf)


class TestBinaryDataE7AndRunToolT1(unittest.TestCase):
    def test_e7_webhook_pdf_extract_to_csv_download_and_prune_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e7_pdf.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            pdf_wf = server.store.get_workflow("wf_pdf_to_csv")
            pdf_wf["nodes"][0]["config"]["webhook_secret"] = "pdf-secret-77"
            server.store.save_workflow(pdf_wf)
            try:
                with local_test_client() as client:
                    pdf_bytes = _make_minimal_pdf("Invoice INV-2026-77 Total ZAR 12500")
                    resp = client.post(
                        "/webhook/wf_pdf_to_csv",
                        files={"file": ("invoice.pdf", pdf_bytes, "application/pdf")},
                        headers={"X-Webhook-Secret": "pdf-secret-77"},
                    )
                    self.assertEqual(resp.status_code, 202)
                    ex_id = resp.json()["execution_id"]

                    deadline = time.perf_counter() + 8.0
                    ex = None
                    while time.perf_counter() < deadline:
                        ex = client.get(f"/api/executions/{ex_id}").json()
                        if ex["status"] not in ("queued", "running"):
                            break
                        time.sleep(0.08)

                    self.assertIsNotNone(ex)
                    self.assertEqual(ex["status"], "success")
                    extracted = ex["node_results"]["pf2"]["outputs"]["main"][0]
                    self.assertIn("Invoice INV-2026-77 Total ZAR 12500", extracted["text"])
                    self.assertEqual(extracted["page_count"], 1)

                    csv_out = ex["node_results"]["pf4"]["outputs"]["main"][0]
                    csv_ref = csv_out["binary"]["data"]["ref"]
                    self.assertEqual(csv_out["binary"]["data"]["mime_type"], "text/csv")

                    # Download / preview CSV via /api/binary/{ref}
                    dl = client.get(f"/api/binary/{csv_ref}?download=1")
                    self.assertEqual(dl.status_code, 200)
                    self.assertIn("Invoice INV-2026-77 Total ZAR 12500", dl.text)

                    # Pruning execution removes its binary directory from disk
                    ex_bin_dir = BINARY_DIR / ex_id
                    self.assertTrue(ex_bin_dir.exists())
                    pr = client.delete("/api/executions/prune?keep=0")
                    self.assertEqual(pr.status_code, 200)
                    self.assertFalse(ex_bin_dir.exists())
            finally:
                server.store = orig_store
                server.job_queue = orig_queue

    def test_e7_xlsx_docx_zip_roundtrip_and_traversal_blocked(self) -> None:
        # Path traversal refusal
        with self.assertRaises(ValueError):
            resolve_binary_ref("../../etc/passwd")

        # XLSX Convert -> Extract roundtrip
        wf_xlsx = {
            "id": "wf_xlsx",
            "name": "XLSX Roundtrip",
            "nodes": [
                {"id": "x1", "type": "manual_trigger", "name": "Rows", "config": {"payload": '[{"sku": "A1", "qty": 5}, {"sku": "B2", "qty": 12}]'}},
                {"id": "x2", "type": "convert_to_file", "name": "To XLSX", "config": {"format": "xlsx", "file_name": "stock.xlsx"}},
                {"id": "x3", "type": "extract_file", "name": "From XLSX", "config": {"format": "xlsx"}},
            ],
            "edges": [
                {"id": "e1", "source": "x1", "sourceHandle": "main", "target": "x2"},
                {"id": "e2", "source": "x2", "sourceHandle": "main", "target": "x3"},
            ],
        }
        rec = asyncio.run(run_workflow(wf_xlsx, {}, execution_id="ex_test_xlsx"))
        self.assertEqual(rec["status"], "success")
        rows = rec["node_results"]["x3"]["outputs"]["main"]
        self.assertEqual(rows, [{"sku": "A1", "qty": 5}, {"sku": "B2", "qty": 12}])

        # DOCX Extract + Zip/Unzip roundtrip
        import docx

        doc = docx.Document()
        doc.add_paragraph("Mandate Section 4.1: Max 10% single issuer.")
        bio = io.BytesIO()
        doc.save(bio)
        docx_meta = save_binary("ex_test_docx", bio.getvalue(), "mandate.docx")

        wf_doc_zip = {
            "id": "wf_doc_zip",
            "name": "DOCX & Zip",
            "nodes": [
                {"id": "d1", "type": "manual_trigger", "name": "Start", "config": {"payload": "{}"}},
                {"id": "d2", "type": "extract_file", "name": "Read DOCX", "config": {"format": "docx"}},
                {"id": "d3", "type": "compress_zip", "name": "Zip It", "config": {"operation": "zip", "file_name": "pack.zip"}},
                {"id": "d4", "type": "compress_zip", "name": "Unzip It", "config": {"operation": "unzip"}},
            ],
            "edges": [
                {"id": "e1", "source": "d1", "sourceHandle": "main", "target": "d2"},
                {"id": "e2", "source": "d2", "sourceHandle": "main", "target": "d3"},
                {"id": "e3", "source": "d3", "sourceHandle": "main", "target": "d4"},
            ],
        }
        drec = asyncio.run(
            run_workflow(wf_doc_zip, {}, trigger_payload={"binary": {"data": docx_meta}}, execution_id="ex_test_docx")
        )
        self.assertEqual(drec["status"], "success")
        self.assertIn("Max 10% single issuer", drec["node_results"]["d2"]["outputs"]["main"][0]["text"])
        self.assertEqual(drec["node_results"]["d4"]["outputs"]["main"][0]["file_name"], "mandate.docx")

        # Cleanup test binary dirs
        from flowforge.binary import cleanup_execution_binaries

        cleanup_execution_binaries(["ex_test_xlsx", "ex_test_docx"])

    def test_t1_run_tool_allowlist_governance_flow_and_unlisted_refused(self) -> None:
        # Unlisted tool MUST be refused by allowlist security boundary
        with self.assertRaises(ValueError):
            asyncio.run(execute_allowlisted_tool("rm -rf /", [{}]))

        # Warn exit code (1) routed to warn port
        port_w, res_w = asyncio.run(
            execute_allowlisted_tool("mandate_check", [{"max_single_issuer_pct": 9.5, "mandate_cap_pct": 10.0}])
        )
        self.assertEqual(port_w, "warn")
        self.assertEqual(res_w["exit_code"], 1)

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "t1.db"
            orig_store = server.store
            orig_queue = server.job_queue
            server.store = Store(db_path)
            server.job_queue = JobQueue(lambda: server.store)
            seed_if_empty(server.store)
            try:
                with local_test_client() as client:
                    # /api/tools exposes allowlist
                    tools_r = client.get("/api/tools").json()["tools"]
                    self.assertIn("data_quality_monitor", {t["name"] for t in tools_r})
                    self.assertIn("mandate_check", {t["name"] for t in tools_r})

                    # Default seeded run: 12.4% > 10% cap -> DQ ok -> Mandate blocked -> Escalate Mandate Breach!
                    r_blk = client.post("/api/workflows/wf_tool_governance/run", json={}).json()
                    self.assertEqual(r_blk["status"], "success")
                    self.assertIn("ok", r_blk["node_results"]["tg2"]["outputs"])
                    self.assertIn("blocked", r_blk["node_results"]["tg3"]["outputs"])
                    self.assertEqual(r_blk["node_results"]["tg4"]["status"], "success")
                    self.assertEqual(r_blk["node_results"]["tg5"]["status"], "skipped")
                    self.assertEqual(r_blk["node_results"]["tg4"]["outputs"]["main"][0]["action"], "BLOCKED")

                    # Clean run: 6.0% <= 10% cap -> DQ ok -> Mandate ok -> Approve Client Pack!
                    r_ok = client.post(
                        "/api/workflows/wf_tool_governance/run",
                        json={"payload": {"fund": "Balanced Growth Fund", "nav": 124500000, "max_single_issuer_pct": 6.0, "mandate_cap_pct": 10.0}},
                    ).json()
                    self.assertEqual(r_ok["status"], "success")
                    self.assertEqual(r_ok["node_results"]["tg5"]["status"], "success")
                    self.assertEqual(r_ok["node_results"]["tg4"]["status"], "skipped")
                    self.assertEqual(r_ok["node_results"]["tg5"]["outputs"]["main"][0]["action"], "SEND_PACK")
            finally:
                server.store = orig_store
                server.job_queue = orig_queue


if __name__ == "__main__":
    unittest.main()
