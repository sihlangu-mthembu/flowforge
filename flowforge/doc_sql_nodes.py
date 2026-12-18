"""Part 3 (D): Analytical SQL (DuckDB / SQLite fallback), Excel Template Read/Write & Word (.docx) Template Fill."""

from __future__ import annotations

import io
import json
import re
import sqlite3
from pathlib import Path
from typing import Any

from flowforge.binary import resolve_binary_ref, save_binary
from flowforge.expressions import resolve_value

WORKSPACE_DIR = Path(__file__).resolve().parent.parent / "data" / "workspace"

DOC_SQL_NODE_SPECS: list[dict[str, Any]] = [
    {
        "type": "sql_analytics",
        "label": "SQL Analytics (DuckDB / In-Memory)",
        "category": "Data",
        "color": "#0284c7",
        "icon": "🧮",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Run read-only analytical SQL (GROUP BY, joins, window functions, CTEs) over incoming items exposed as table `items` (uses DuckDB when installed, SQLite fallback).",
        "fields": [
            {
                "name": "query",
                "label": "Analytical SQL query against table `items`",
                "kind": "textarea",
                "default": "SELECT fund, COUNT(*) AS cnt, SUM(amount) AS total FROM items GROUP BY fund ORDER BY total DESC",
            },
            {"name": "table_name", "label": "Table name for incoming items (default: items)", "kind": "text", "default": "items"},
        ],
    },
    {
        "type": "excel_template",
        "label": "Excel Template (Read / Fill Preserving Formulas)",
        "category": "Data",
        "color": "#15803d",
        "icon": "📗",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Read multi-sheet/named-range typed cells from an XLSX binary, or fill an existing XLSX template preserving formatting and formulas.",
        "fields": [
            {"name": "operation", "label": "Operation", "kind": "select", "options": ["write_template", "read_sheets"], "default": "write_template"},
            {"name": "binary_property", "label": "Input binary property (optional template or workbook)", "kind": "text", "default": "data"},
            {"name": "template_file", "label": "Optional workspace template filename (e.g. report_tpl.xlsx)", "kind": "text", "default": ""},
            {"name": "sheet_name", "label": "Target sheet name (blank = active sheet)", "kind": "text", "default": ""},
            {"name": "cell_map", "label": "Cell / named-range assignments JSON ({'B2': '{{ $json.fund }}'})", "kind": "json", "default": "{}"},
            {"name": "table_rows_expr", "label": "Optional rows expression to append into template table", "kind": "text", "default": ""},
            {"name": "table_start_row", "label": "Start row for table_rows_expr (0 = skip table write)", "kind": "number", "default": 0},
            {"name": "output_filename", "label": "Output filename (.xlsx)", "kind": "text", "default": "filled_report.xlsx"},
        ],
    },
    {
        "type": "doc_template",
        "label": "Word Document Template (.docx)",
        "category": "Data",
        "color": "#2563eb",
        "icon": "📘",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Fill {{ key }} placeholders in a .docx template (preserving paragraphs & tables) or build a formatted .docx report as a binary file.",
        "fields": [
            {"name": "binary_property", "label": "Optional input binary .docx template property", "kind": "text", "default": "data"},
            {"name": "template_file", "label": "Optional workspace .docx template filename", "kind": "text", "default": ""},
            {"name": "replacements", "label": "Placeholder replacements JSON ({'client': '{{ $json.client }}'})", "kind": "json", "default": "{}"},
            {"name": "title", "label": "Document title (when creating a new .docx without template)", "kind": "text", "default": "FlowForge Report"},
            {"name": "body_text", "label": "Body paragraphs (when creating a new .docx without template)", "kind": "textarea", "default": ""},
            {"name": "output_filename", "label": "Output filename (.docx)", "kind": "text", "default": "document.docx"},
        ],
    },
]

DOC_SQL_NODE_TYPES = {s["type"] for s in DOC_SQL_NODE_SPECS}
_SAFE_TBL_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_READONLY_SQL_RE = re.compile(r"^\s*(?:SELECT|WITH)\b", re.I)
_FORBIDDEN_SQL_RE = re.compile(
    r"\b(?:INSERT|UPDATE|DELETE|DROP|ALTER|ATTACH|DETACH|CREATE|COPY|PRAGMA|SET|INSTALL|LOAD|EXPORT|IMPORT)\b",
    re.I,
)
_SQL_STRING_LITERAL_RE = re.compile(r"'(?:''|[^'])*'")
DEFAULT_SQL_MAX_ROWS = 10_000


def _strip_sql_string_literals(sql: str) -> str:
    """Replace SQL single-quoted string literals with '' so keyword checks ignore literal text (e.g. WHERE note = 'update')."""
    return _SQL_STRING_LITERAL_RE.sub("''", sql)


def _run_sql_over_items(
    items: list[dict[str, Any]],
    query: str,
    table_name: str = "items",
    *,
    force_engine: str | None = None,
    max_rows: int = DEFAULT_SQL_MAX_ROWS,
) -> tuple[list[dict[str, Any]], str]:
    """Execute read-only analytical SQL over incoming items using locked-down DuckDB (no external access) or SQLite fallback."""
    q = str(query or "").strip()
    q_stripped = _strip_sql_string_literals(q)
    if not q or not _READONLY_SQL_RE.match(q_stripped) or _FORBIDDEN_SQL_RE.search(q_stripped):
        raise ValueError("SQL Analytics only allows read-only SELECT / WITH queries.")
    tname = table_name if _SAFE_TBL_RE.match(table_name) else "items"
    clean_rows = [{k: v for k, v in r.items() if k != "binary"} for r in items if isinstance(r, dict)]
    cols = list(dict.fromkeys(k for r in clean_rows for k in r.keys()))
    if not cols:
        return [], "sqlite"

    # Prefer locked-down DuckDB (enable_external_access=False, lock_configuration=True) so file/URL table functions
    # like read_text, read_csv, read_parquet, read_json, glob, and httpfs are blocked at the engine level.
    if force_engine != "sqlite":
        try:
            import duckdb  # type: ignore

            con = None
            try:
                con = duckdb.connect(
                    database=":memory:",
                    config={"enable_external_access": False, "lock_configuration": True},
                )
            except Exception:
                # If the installed DuckDB does not support these lockdown options, fall back safely to SQLite.
                con = None

            if con is not None:
                try:
                    col_defs = []
                    for c in cols:
                        sample = next((r[c] for r in clean_rows if r.get(c) is not None), None)
                        ctype = "DOUBLE" if isinstance(sample, (int, float)) and not isinstance(sample, bool) else "VARCHAR"
                        col_defs.append(f'"{c}" {ctype}')
                    con.execute(f'CREATE TABLE "{tname}" ({", ".join(col_defs)})')
                    placeholders = ", ".join("?" for _ in cols)
                    for r in clean_rows:
                        vals = [
                            json.dumps(r.get(c)) if isinstance(r.get(c), (dict, list)) else r.get(c)
                            for c in cols
                        ]
                        con.execute(f'INSERT INTO "{tname}" VALUES ({placeholders})', vals)
                    rel = con.execute(q)
                    out_cols = [d[0] for d in rel.description]
                    fetched = rel.fetchmany(max(1, int(max_rows)))
                    return [dict(zip(out_cols, row)) for row in fetched], "duckdb"
                finally:
                    con.close()
        except ImportError:
            pass

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    try:
        col_defs = []
        for c in cols:
            sample = next((r[c] for r in clean_rows if r.get(c) is not None), None)
            ctype = "REAL" if isinstance(sample, (int, float)) and not isinstance(sample, bool) else "TEXT"
            col_defs.append(f'"{c}" {ctype}')
        conn.execute(f'CREATE TABLE "{tname}" ({", ".join(col_defs)})')
        placeholders = ", ".join("?" for _ in cols)
        for r in clean_rows:
            vals = [
                json.dumps(r.get(c)) if isinstance(r.get(c), (dict, list)) else r.get(c)
                for c in cols
            ]
            conn.execute(f'INSERT INTO "{tname}" VALUES ({placeholders})', vals)
        cur = conn.execute(q)
        rows = cur.fetchmany(max(1, int(max_rows)))
        return [dict(row) for row in rows], "sqlite"
    finally:
        conn.close()


def _load_template_bytes(item: dict[str, Any], bprop: str, tpl_file: str) -> bytes | None:
    bmeta = (item.get("binary") or {}).get(bprop) if isinstance(item, dict) else None
    if bmeta and bmeta.get("ref"):
        return resolve_binary_ref(bmeta["ref"]).read_bytes()
    if tpl_file.strip():
        WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
        path = WORKSPACE_DIR / Path(tpl_file.strip()).name
        if path.exists():
            return path.read_bytes()
        raise FileNotFoundError(f"Template file not found in workspace: {path.name}")
    return None


def execute_doc_sql_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
) -> dict[str, list[dict[str, Any]]]:
    ntype = node["type"]
    cfg = node.get("config") or {}

    def _res(val: Any, item: dict[str, Any], idx: int = 0, field_name: str = "") -> Any:
        return resolve_value(
            val, item, node_outputs, secrets_map, items=items, run_index=idx, workflow=workflow, execution_id=execution_id, field_name=field_name
        )

    if ntype == "sql_analytics":
        first = items[0] if items else {}
        query = str(_res(cfg.get("query") or "", first, 0, "query"))
        tname = str(cfg.get("table_name") or "items").strip() or "items"
        rows, engine_used = _run_sql_over_items(items, query, tname)
        return {"main": [{**r, "_sql_engine": engine_used} for r in rows]}

    if ntype == "excel_template":
        import openpyxl

        op = str(cfg.get("operation") or "write_template").lower()
        bprop = str(cfg.get("binary_property") or "data").strip()
        tpl_file = str(cfg.get("template_file") or "")
        first = items[0] if items else {}

        if op == "read_sheets":
            raw_bytes = _load_template_bytes(first, bprop, tpl_file)
            if raw_bytes is None:
                raise ValueError("excel_template read_sheets requires a binary workbook or template_file")
            wb = openpyxl.load_workbook(io.BytesIO(raw_bytes), data_only=True)
            sheets_data: dict[str, list[dict[str, Any]]] = {}
            for sname in wb.sheetnames:
                ws = wb[sname]
                rows_iter = list(ws.iter_rows(values_only=True))
                if not rows_iter:
                    sheets_data[sname] = []
                    continue
                headers = [str(h if h is not None else f"col_{i}") for i, h in enumerate(rows_iter[0])]
                sheets_data[sname] = [
                    {headers[i]: (row[i] if i < len(row) else None) for i in range(len(headers))}
                    for row in rows_iter[1:]
                    if any(v is not None for v in row)
                ]
            named_ranges: dict[str, Any] = {}
            for dname, defn in wb.defined_names.items():
                try:
                    for title, coord in defn.destinations:
                        if title in wb.sheetnames:
                            cell_or_rng = wb[title][coord]
                            if hasattr(cell_or_rng, "value"):
                                named_ranges[dname] = cell_or_rng.value
                except Exception:
                    continue
            return {"main": [{"sheet_names": wb.sheetnames, "sheets": sheets_data, "named_ranges": named_ranges}]}

        # write_template: open existing template preserving formatting/formulas, or start a fresh workbook
        raw_bytes = _load_template_bytes(first, bprop, tpl_file)
        wb = openpyxl.load_workbook(io.BytesIO(raw_bytes)) if raw_bytes is not None else openpyxl.Workbook()
        target_sheet = str(cfg.get("sheet_name") or "").strip()
        ws = wb[target_sheet] if (target_sheet and target_sheet in wb.sheetnames) else wb.active

        raw_cmap = cfg.get("cell_map") or "{}"
        cmap = json.loads(raw_cmap) if isinstance(raw_cmap, str) and raw_cmap.strip() else (raw_cmap if isinstance(raw_cmap, dict) else {})
        resolved_map = _res(cmap, first, 0, "cell_map")
        cells_written = 0
        for coord_or_name, val in (resolved_map or {}).items():
            key = str(coord_or_name).strip()
            if key in wb.defined_names:
                for title, coord in wb.defined_names[key].destinations:
                    if title in wb.sheetnames:
                        wb[title][coord] = val
                        cells_written += 1
            elif "!" in key:
                sname, cell_ref = key.split("!", 1)
                if sname in wb.sheetnames:
                    wb[sname][cell_ref] = val
                    cells_written += 1
            else:
                ws[key] = val
                cells_written += 1

        start_row = int(cfg.get("table_start_row") or 0)
        rows_expr = str(cfg.get("table_rows_expr") or "").strip()
        rows_written = 0
        if start_row > 0 and rows_expr:
            tbl_rows = _res(rows_expr, first, 0, "table_rows_expr")
            if isinstance(tbl_rows, list) and tbl_rows:
                keys = list(dict.fromkeys(k for r in tbl_rows if isinstance(r, dict) for k in r.keys()))
                for r_offset, row in enumerate(tbl_rows):
                    if isinstance(row, dict):
                        for c_idx, k in enumerate(keys, start=1):
                            ws.cell(row=start_row + r_offset, column=c_idx, value=row.get(k))
                        rows_written += 1

        bio = io.BytesIO()
        wb.save(bio)
        out_name = str(_res(cfg.get("output_filename") or "filled_report.xlsx", first, 0, "output_filename")).strip() or "filled_report.xlsx"
        bmeta = save_binary(
            execution_id or "adhoc",
            bio.getvalue(),
            out_name,
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )
        return {
            "main": [
                {
                    "file_name": bmeta["file_name"],
                    "cells_written": cells_written,
                    "rows_written": rows_written,
                    "size": bmeta["size"],
                    "binary": {bprop: bmeta},
                }
            ]
        }

    if ntype == "doc_template":
        import docx

        bprop = str(cfg.get("binary_property") or "data").strip()
        tpl_file = str(cfg.get("template_file") or "")
        first = items[0] if items else {}
        raw_repl = cfg.get("replacements") or "{}"
        repl_obj = json.loads(raw_repl) if isinstance(raw_repl, str) and raw_repl.strip() else (raw_repl if isinstance(raw_repl, dict) else {})
        resolved_repl = {str(k): str(v) for k, v in (_res(repl_obj, first, 0, "replacements") or {}).items()}

        raw_bytes = _load_template_bytes(first, bprop, tpl_file)
        if raw_bytes is not None:
            doc = docx.Document(io.BytesIO(raw_bytes))

            def _replace_in_paragraph(para: Any) -> int:
                count = 0
                full_text = para.text
                new_text = full_text
                for k, v in resolved_repl.items():
                    token_a = "{{" + k + "}}"
                    token_b = "{{ " + k + " }}"
                    if token_a in new_text:
                        new_text = new_text.replace(token_a, v)
                        count += 1
                    if token_b in new_text:
                        new_text = new_text.replace(token_b, v)
                        count += 1
                if new_text != full_text:
                    if para.runs:
                        para.runs[0].text = new_text
                        for r in para.runs[1:]:
                            r.text = ""
                    else:
                        para.text = new_text
                return count

            replaced = 0
            for p in doc.paragraphs:
                replaced += _replace_in_paragraph(p)
            for tbl in doc.tables:
                for row in tbl.rows:
                    for cell in row.cells:
                        for p in cell.paragraphs:
                            replaced += _replace_in_paragraph(p)
        else:
            doc = docx.Document()
            title_txt = str(_res(cfg.get("title") or "FlowForge Report", first, 0, "title"))
            body_txt = str(_res(cfg.get("body_text") or "", first, 0, "body_text"))
            doc.add_heading(title_txt, level=1)
            for line in body_txt.splitlines():
                if line.strip():
                    doc.add_paragraph(line)
            replaced = len(resolved_repl)
            if resolved_repl:
                tbl = doc.add_table(rows=1, cols=2)
                tbl.rows[0].cells[0].text = "Field"
                tbl.rows[0].cells[1].text = "Value"
                for k, v in resolved_repl.items():
                    r = tbl.add_row().cells
                    r[0].text = k
                    r[1].text = v

        bio = io.BytesIO()
        doc.save(bio)
        out_name = str(_res(cfg.get("output_filename") or "document.docx", first, 0, "output_filename")).strip() or "document.docx"
        bmeta = save_binary(
            execution_id or "adhoc",
            bio.getvalue(),
            out_name,
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        )
        return {
            "main": [
                {
                    "file_name": bmeta["file_name"],
                    "placeholders_replaced": replaced,
                    "size": bmeta["size"],
                    "binary": {bprop: bmeta},
                }
            ]
        }

    raise ValueError(f"Unknown doc/sql node type: {ntype}")
