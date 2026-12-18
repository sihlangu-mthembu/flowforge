"""Part 3 (T/C3/D): Form Trigger, Chat Trigger, SQL Watermark Poller, Data Validation Gate & Public Finance Data (SARB/ECB/WB/FRED)."""

from __future__ import annotations

import datetime
import json
import re
import sqlite3
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx

from flowforge.expressions import resolve_value

WORKSPACE_DIR = Path(__file__).resolve().parent.parent / "data" / "workspace"

V2_NODE_SPECS: list[dict[str, Any]] = [
    {
        "type": "form_trigger",
        "label": "Form Trigger (Hosted UI)",
        "category": "Triggers",
        "color": "#f97316",
        "icon": "📝",
        "inputs": [],
        "outputs": ["main"],
        "description": "Hosted local form page at /forms/<workflow_id> supporting text, number, date, dropdown, and file uploads.",
        "fields": [
            {"name": "title", "label": "Form Title", "kind": "text", "default": "Submit Request"},
            {"name": "description", "label": "Instructions shown above the form", "kind": "textarea", "default": "Fill out the fields below to trigger this workflow."},
            {
                "name": "fields",
                "label": "Form fields JSON ([{name, label, type, required, options}])",
                "kind": "json",
                "default": '[{"name": "requester", "label": "Your Name", "type": "text", "required": true}, {"name": "amount", "label": "Amount (ZAR)", "type": "number", "required": true}]',
            },
            {"name": "sample_payload", "label": "Sample payload (for manual test runs)", "kind": "json", "default": '{"requester": "Analyst", "amount": 5000}'},
        ],
    },
    {
        "type": "chat_trigger",
        "label": "Chat Trigger (Hosted UI)",
        "category": "Triggers",
        "color": "#ec4899",
        "icon": "💬",
        "inputs": [],
        "outputs": ["main"],
        "description": "Hosted local chat page at /chat/<workflow_id> connected to an agent/RAG workflow with session memory.",
        "fields": [
            {"name": "title", "label": "Chat Assistant Title", "kind": "text", "default": "FlowForge Assistant"},
            {"name": "welcome_message", "label": "Welcome message", "kind": "text", "default": "Ask a question about your policies or workflows."},
            {"name": "sample_payload", "label": "Sample payload (for manual test runs)", "kind": "json", "default": '{"message": "What is our single issuer limit?", "session_id": "chat_demo"}'},
        ],
    },
    {
        "type": "sql_poll_trigger",
        "label": "SQL New-Rows Trigger (Watermark)",
        "category": "Triggers",
        "color": "#10b981",
        "icon": "🔄",
        "inputs": [],
        "outputs": ["main", "error"],
        "description": "Stateful SQL poller tracking a watermark column in SQLite poll_state so only newly inserted/updated rows trigger runs.",
        "fields": [
            {"name": "connection_url", "label": "Workspace SQLite DB filename", "kind": "text", "default": "ops_log.db"},
            {"name": "table", "label": "Table name", "kind": "text", "default": "orders"},
            {"name": "watermark_column", "label": "Monotonic watermark column (e.g. id or updated_at)", "kind": "text", "default": "id"},
            {"name": "state_key", "label": "Optional state key (defaults to node id)", "kind": "text", "default": ""},
        ],
    },
    {
        "type": "validate_data",
        "label": "Data Validation Gate",
        "category": "Data",
        "color": "#059669",
        "icon": "🛡",
        "inputs": ["main"],
        "outputs": ["valid", "invalid", "error"],
        "description": "Validate every row against a per-column schema (type, required, min, max, regex, unique); routes clean rows to valid and failures with reasons to invalid.",
        "fields": [
            {
                "name": "schema",
                "label": "Column rules JSON ({col: {type, required, min, max, regex, unique}})",
                "kind": "json",
                "default": '{"fund": {"type": "string", "required": true}, "return_pct": {"type": "number", "required": true, "min": -50, "max": 100}}',
            },
            {"name": "fail_on_empty", "label": "Route empty input to invalid (fail-safe)", "kind": "boolean", "default": True},
        ],
    },
    {
        "type": "public_finance_data",
        "label": "Public Finance Data (SARB/ECB/WB/FRED)",
        "category": "Actions",
        "color": "#0284c7",
        "icon": "📈",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Fetch reference rates & macro indicators from SARB, ECB, World Bank, or FRED, stamping source and retrieved_at on every item.",
        "fields": [
            {"name": "source", "label": "Data provider", "kind": "select", "options": ["sarb", "ecb", "world_bank", "fred"], "default": "sarb"},
            {"name": "series", "label": "Series / indicator code (e.g. USDZAR, FP.CPI.TOTL.ZG, DGS10)", "kind": "text", "default": "USDZAR"},
            {"name": "country", "label": "Country ISO code (World Bank, default ZAF)", "kind": "text", "default": "ZAF"},
            {"name": "api_key", "label": "API Key (required only for FRED: {{ $secret.FRED_KEY }})", "kind": "text", "default": ""},
            {"name": "api_base_url", "label": "Optional API base URL override (for local mock testing)", "kind": "text", "default": ""},
        ],
    },
]

V2_NODE_TYPES = {s["type"] for s in V2_NODE_SPECS}
V2_TRIGGER_TYPES = {"form_trigger", "chat_trigger", "sql_poll_trigger"}
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_rows_against_schema(
    items: list[dict[str, Any]],
    schema: dict[str, dict[str, Any]],
    *,
    fail_on_empty: bool = True,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Deterministic per-column data validation gate (type, required, min, max, regex, unique)."""
    if not items:
        if fail_on_empty:
            return [], [{"validation_errors": ["Empty input dataset; failing safe to invalid."]}]
        return [], []

    seen_unique: dict[str, set[str]] = {col: set() for col, r in schema.items() if isinstance(r, dict) and r.get("unique")}
    valid: list[dict[str, Any]] = []
    invalid: list[dict[str, Any]] = []

    for idx, row in enumerate(items):
        if not isinstance(row, dict):
            invalid.append({"row_index": idx, "raw": row, "validation_errors": ["Row is not a JSON object"]})
            continue
        errs: list[str] = []
        for col, rule in schema.items():
            if not isinstance(rule, dict):
                continue
            val = row.get(col)
            missing = val is None or val == ""
            if rule.get("required") and missing:
                errs.append(f"'{col}' is required (missing/empty)")
                continue
            if missing:
                continue

            expected_type = str(rule.get("type") or "").lower()
            num_val: float | None = None
            if expected_type == "boolean":
                if not isinstance(val, bool):
                    errs.append(f"'{col}' must be boolean, got {type(val).__name__}")
            elif expected_type in ("number", "integer"):
                if isinstance(val, bool):
                    errs.append(f"'{col}' must be {expected_type}, got boolean")
                else:
                    try:
                        num_val = float(val)
                        if expected_type == "integer" and not float(num_val).is_integer():
                            errs.append(f"'{col}' must be an integer, got {val!r}")
                    except (TypeError, ValueError):
                        errs.append(f"'{col}' must be {expected_type}, got {val!r}")
            elif expected_type == "string":
                if not isinstance(val, str):
                    errs.append(f"'{col}' must be string, got {type(val).__name__}")

            if num_val is not None:
                if rule.get("min") is not None and num_val < float(rule["min"]):
                    errs.append(f"'{col}' value {num_val} < min {rule['min']}")
                if rule.get("max") is not None and num_val > float(rule["max"]):
                    errs.append(f"'{col}' value {num_val} > max {rule['max']}")

            if rule.get("regex"):
                if not re.search(str(rule["regex"]), str(val)):
                    errs.append(f"'{col}' value {val!r} does not match regex {rule['regex']!r}")

            if col in seen_unique:
                sval = str(val)
                if sval in seen_unique[col]:
                    errs.append(f"'{col}' duplicate value {val!r} violates unique constraint")
                else:
                    seen_unique[col].add(sval)

        if errs:
            invalid.append({**row, "row_index": idx, "validation_errors": errs})
        else:
            valid.append({**row, "_validated": True})
    return valid, invalid


async def execute_v2_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    trigger_payload: Any = None,
    store: Any = None,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
) -> dict[str, list[dict[str, Any]]]:
    ntype = node["type"]
    cfg = node.get("config") or {}

    def _res(val: Any, item: dict[str, Any], idx: int = 0, field_name: str = "") -> Any:
        return resolve_value(
            val, item, node_outputs, secrets_map, items=items, run_index=idx, workflow=workflow, execution_id=execution_id, field_name=field_name
        )

    if ntype in ("form_trigger", "chat_trigger"):
        if trigger_payload is not None:
            out = trigger_payload if isinstance(trigger_payload, list) else [trigger_payload]
            return {"main": [x if isinstance(x, dict) else {"value": x} for x in out]}
        raw_sample = cfg.get("sample_payload") or "{}"
        parsed = json.loads(raw_sample) if isinstance(raw_sample, str) and raw_sample.strip() else (raw_sample or {})
        out = parsed if isinstance(parsed, list) else [parsed]
        return {"main": [x if isinstance(x, dict) else {"value": x} for x in out]}

    if ntype == "sql_poll_trigger":
        conn_url = str(cfg.get("connection_url") or "ops_log.db").strip()
        table = str(cfg.get("table") or "").strip()
        wm_col = str(cfg.get("watermark_column") or "id").strip()
        if not _SAFE_IDENT_RE.match(table) or not _SAFE_IDENT_RE.match(wm_col):
            raise ValueError("SQL New-Rows Trigger requires valid alphanumeric table and watermark_column identifiers")
        state_key = str(cfg.get("state_key") or f"sql_poll:{node.get('id', 'default')}:{conn_url}:{table}").strip()
        prev = store.get_poll_state(state_key) if store is not None else {}
        last_wm = prev.get("watermark")

        WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
        db_file = WORKSPACE_DIR / Path(conn_url.replace("sqlite:///", "")).name
        conn = sqlite3.connect(db_file)
        conn.row_factory = sqlite3.Row
        try:
            if last_wm is not None:
                rows = conn.execute(
                    f"SELECT * FROM {table} WHERE {wm_col} > ? ORDER BY {wm_col} ASC",
                    (last_wm,),
                ).fetchall()
            else:
                rows = conn.execute(f"SELECT * FROM {table} ORDER BY {wm_col} ASC").fetchall()
            out = [dict(r) for r in rows]
        finally:
            conn.close()

        if out and store is not None:
            store.set_poll_state(state_key, {"watermark": out[-1][wm_col]})
        return {"main": out}

    if ntype == "validate_data":
        raw_schema = cfg.get("schema") or "{}"
        schema = json.loads(raw_schema) if isinstance(raw_schema, str) and raw_schema.strip() else (raw_schema if isinstance(raw_schema, dict) else {})
        fail_empty = bool(cfg.get("fail_on_empty", True))
        valid, invalid = validate_rows_against_schema(items, schema, fail_on_empty=fail_empty)
        return {"valid": valid, "invalid": invalid}

    if ntype == "public_finance_data":
        source = str(cfg.get("source") or "sarb").strip().lower()
        first = items[0] if items else {}
        series = str(_res(cfg.get("series", "USDZAR"), first, 0, "series")).strip()
        country = str(_res(cfg.get("country", "ZAF"), first, 0, "country")).strip() or "ZAF"
        api_key = str(_res(cfg.get("api_key", ""), first, 0, "api_key")).strip()
        override_base = str(cfg.get("api_base_url") or "").rstrip("/")
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")

        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
            if source == "sarb":
                base = override_base or "https://custom.resbank.co.za/SarbWebApi/WebIndicators/Shared"
                url = f"{base}/GetTimeseriesObservations/{quote(series)}"
                r = await client.get(url)
                r.raise_for_status()
                raw = r.json()
                obs = raw if isinstance(raw, list) else (raw.get("observations") or [raw])
            elif source == "ecb":
                base = override_base or "https://data-api.ecb.europa.eu/service/data"
                url = f"{base}/EXR/D.{quote(series)}.EUR.SP00.A?format=jsondata&lastNObservations=5"
                r = await client.get(url)
                r.raise_for_status()
                raw = r.json()
                obs = raw if isinstance(raw, list) else (raw.get("observations") or [raw])
            elif source == "world_bank":
                base = override_base or "https://api.worldbank.org/v2"
                url = f"{base}/country/{quote(country)}/indicator/{quote(series)}?format=json&per_page=10"
                r = await client.get(url)
                r.raise_for_status()
                raw = r.json()
                obs = raw[1] if isinstance(raw, list) and len(raw) > 1 and isinstance(raw[1], list) else (raw if isinstance(raw, list) else [raw])
            elif source == "fred":
                if not api_key and not override_base:
                    raise ValueError("FRED requires an api_key (use {{ $secret.FRED_KEY }})")
                base = override_base or "https://api.stlouisfed.org/fred"
                url = f"{base}/series/observations?series_id={quote(series)}&api_key={quote(api_key)}&file_type=json&limit=10"
                r = await client.get(url)
                r.raise_for_status()
                raw = r.json()
                obs = raw.get("observations") or [raw]
            else:
                raise ValueError(f"Unsupported public finance data source: {source}")

        out = [
            {
                **(o if isinstance(o, dict) else {"value": o}),
                "data_source": source.upper(),
                "series": series,
                "retrieved_at": now_iso,
            }
            for o in obs
        ]
        return {"main": out}

    raise ValueError(f"Unknown v2 node type: {ntype}")
