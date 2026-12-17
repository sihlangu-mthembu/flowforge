"""Built-in FlowForge node catalog and async node executors (12 nodes)."""

from __future__ import annotations

import asyncio
import datetime
import json
import math
import re
import sqlite3
from pathlib import Path
from typing import Any

import httpx

from flowforge.expressions import resolve_value

WORKSPACE_DIR = Path(__file__).resolve().parent.parent / "data" / "workspace"

NODE_CATALOG: list[dict[str, Any]] = [
    # Triggers
    {
        "type": "manual_trigger",
        "label": "Manual Trigger",
        "category": "Triggers",
        "color": "#f59e0b",
        "icon": "▶",
        "inputs": [],
        "outputs": ["main"],
        "description": "Start a workflow manually with an optional JSON test payload.",
        "fields": [
            {"name": "payload", "label": "Test JSON payload", "kind": "json", "default": '{"source": "manual", "amount": 1250, "currency": "USD"}'},
        ],
    },
    {
        "type": "webhook_trigger",
        "label": "Webhook Trigger",
        "category": "Triggers",
        "color": "#f97316",
        "icon": "⚡",
        "inputs": [],
        "outputs": ["main"],
        "description": "Trigger via live HTTP POST/GET to /webhook/<workflow_id>.",
        "fields": [
            {"name": "sample_payload", "label": "Sample payload (for manual test runs)", "kind": "json", "default": '{"event": "invoice.created", "amount": 4200, "customer": "Acme Logistics"}'},
        ],
    },
    {
        "type": "schedule_trigger",
        "label": "Schedule Trigger",
        "category": "Triggers",
        "color": "#eab308",
        "icon": "⏱",
        "inputs": [],
        "outputs": ["main"],
        "description": "Run automatically on a 5-field cron expression or fixed interval when active.",
        "fields": [
            {"name": "cron", "label": "Cron expression (optional, e.g. */5 * * * *)", "kind": "text", "default": ""},
            {"name": "interval_seconds", "label": "Fallback interval (seconds)", "kind": "number", "default": 60},
        ],
    },
    # Actions & Integrations
    {
        "type": "http_request",
        "label": "HTTP Request",
        "category": "Actions",
        "color": "#38bdf8",
        "icon": "🌐",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Call any REST API with expressions, headers, JSON body, and retries.",
        "fields": [
            {"name": "method", "label": "Method", "kind": "select", "options": ["GET", "POST", "PUT", "PATCH", "DELETE"], "default": "GET"},
            {"name": "url", "label": "URL", "kind": "text", "default": "https://api.coinbase.com/v2/exchange-rates?currency=USD"},
            {"name": "headers", "label": "Headers (JSON)", "kind": "json", "default": "{}"},
            {"name": "body", "label": "JSON Body (optional)", "kind": "json", "default": ""},
            {"name": "timeout", "label": "Timeout (s)", "kind": "number", "default": 15},
            {"name": "retries", "label": "Retries on failure (0-5)", "kind": "number", "default": 1},
        ],
    },
    {
        "type": "ai_llm",
        "label": "AI / LLM",
        "category": "Actions",
        "color": "#a855f7",
        "icon": "✦",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Call Gemini or any OpenAI-compatible model using a vault secret.",
        "fields": [
            {"name": "provider", "label": "Provider", "kind": "select", "options": ["gemini", "openai_compatible"], "default": "gemini"},
            {"name": "model", "label": "Model", "kind": "text", "default": "gemini-2.5-flash"},
            {"name": "api_key", "label": "API Key (use {{ $secret.GEMINI_API_KEY }})", "kind": "text", "default": "{{ $secret.GEMINI_API_KEY }}"},
            {"name": "base_url", "label": "Base URL (OpenAI-compatible only)", "kind": "text", "default": "https://api.openai.com/v1"},
            {"name": "system_prompt", "label": "System prompt", "kind": "textarea", "default": "You are a concise operations assistant. Respond clearly."},
            {"name": "prompt", "label": "User prompt", "kind": "textarea", "default": "Summarize this event in one sentence: {{ $json }}"},
            {"name": "retries", "label": "Retries on 429/503 (0-5)", "kind": "number", "default": 2},
        ],
    },
    {
        "type": "notify_webhook",
        "label": "Notify (Slack/Discord)",
        "category": "Actions",
        "color": "#8b5cf6",
        "icon": "🔔",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Send formatted alerts to Slack, Discord, or any JSON webhook URL.",
        "fields": [
            {"name": "channel", "label": "Format", "kind": "select", "options": ["discord", "slack", "generic_json"], "default": "discord"},
            {"name": "webhook_url", "label": "Webhook URL (or {{ $secret.DISCORD_WEBHOOK }})", "kind": "text", "default": "{{ $secret.DISCORD_WEBHOOK }}"},
            {"name": "message", "label": "Message template", "kind": "textarea", "default": "FlowForge alert: {{ $json.message }}"},
            {"name": "retries", "label": "Retries (0-5)", "kind": "number", "default": 1},
        ],
    },
    {
        "type": "sql_query",
        "label": "SQLite Query",
        "category": "Actions",
        "color": "#10b981",
        "icon": "🗄",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Run SQL (CREATE / INSERT / SELECT) against a local workspace SQLite DB.",
        "fields": [
            {"name": "db_file", "label": "Database filename (in data/workspace)", "kind": "text", "default": "ops_log.db"},
            {"name": "setup_sql", "label": "Optional setup SQL (e.g. CREATE TABLE IF NOT EXISTS ...)", "kind": "code", "default": "CREATE TABLE IF NOT EXISTS logs (ts TEXT, label TEXT, value REAL)"},
            {"name": "query", "label": "SQL statement (use ? placeholders)", "kind": "code", "default": "INSERT INTO logs (ts, label, value) VALUES (?, ?, ?)"},
            {"name": "params", "label": "Params JSON array (supports {{ $json... }})", "kind": "json", "default": '["{{ $now }}", "{{ $json.sku }}", "{{ $json.total }}"]'},
        ],
    },
    {
        "type": "code_python",
        "label": "Python Code",
        "category": "Actions",
        "color": "#22c55e",
        "icon": "🐍",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Transform `items` (list of dicts) using Python and set `result`.",
        "fields": [
            {
                "name": "code",
                "label": "Python snippet (input: `items`, set `result`)",
                "kind": "code",
                "default": "result = [{**it, 'processed': True} for it in items]",
            },
        ],
    },
    {
        "type": "file_io",
        "label": "Local File I/O",
        "category": "Actions",
        "color": "#14b8a6",
        "icon": "📄",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Read or write JSON/text files inside data/workspace/.",
        "fields": [
            {"name": "operation", "label": "Operation", "kind": "select", "options": ["write_json", "read_json", "append_line"], "default": "write_json"},
            {"name": "filename", "label": "Filename (inside data/workspace)", "kind": "text", "default": "output.json"},
            {"name": "content", "label": "Line content (for append_line)", "kind": "text", "default": "{{ $now }} | {{ $json }}"},
        ],
    },
    # Logic & Flow Control
    {
        "type": "if_branch",
        "label": "If Branch",
        "category": "Logic",
        "color": "#ec4899",
        "icon": "⑂",
        "inputs": ["main"],
        "outputs": ["true", "false"],
        "description": "Route items to `true` or `false` output ports based on a condition.",
        "fields": [
            {"name": "left", "label": "Left value (expression)", "kind": "text", "default": "{{ $json.amount }}"},
            {"name": "operator", "label": "Operator", "kind": "select", "options": ["gt", "lt", "equals", "not_equals", "contains", "exists", "regex"], "default": "gt"},
            {"name": "right", "label": "Right value", "kind": "text", "default": "1000"},
        ],
    },
    {
        "type": "switch",
        "label": "Switch",
        "category": "Logic",
        "color": "#f43f5e",
        "icon": "⇄",
        "inputs": ["main"],
        "outputs": ["route_0", "route_1", "fallback"],
        "description": "Route items across multiple branches by matching a value.",
        "fields": [
            {"name": "value", "label": "Value to match", "kind": "text", "default": "{{ $json.event }}"},
            {"name": "case_0", "label": "Route 0 equals", "kind": "text", "default": "invoice.created"},
            {"name": "case_1", "label": "Route 1 equals", "kind": "text", "default": "alert.high"},
        ],
    },
    {
        "type": "delay",
        "label": "Delay",
        "category": "Logic",
        "color": "#64748b",
        "icon": "⏳",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Pause execution for N seconds (max 30s locally).",
        "fields": [
            {"name": "seconds", "label": "Seconds", "kind": "number", "default": 1},
        ],
    },
    # Data Transformation
    {
        "type": "set_fields",
        "label": "Set Fields",
        "category": "Data",
        "color": "#06b6d4",
        "icon": "✎",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Create or overwrite JSON fields using expressions.",
        "fields": [
            {"name": "fields", "label": "Fields to set (JSON)", "kind": "json", "default": '{"timestamp": "{{ $now }}", "status": "ok"}'},
            {"name": "keep_existing", "label": "Keep existing fields", "kind": "boolean", "default": True},
        ],
    },
    {
        "type": "filter_items",
        "label": "Filter Items",
        "category": "Data",
        "color": "#0ea5e9",
        "icon": "⧩",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Keep only items matching a condition.",
        "fields": [
            {"name": "left", "label": "Field / expression", "kind": "text", "default": "{{ $json.ok }}"},
            {"name": "operator", "label": "Operator", "kind": "select", "options": ["equals", "not_equals", "gt", "lt", "contains", "exists", "regex"], "default": "equals"},
            {"name": "right", "label": "Expected value", "kind": "text", "default": "True"},
        ],
    },
    {
        "type": "split_out",
        "label": "Split Out",
        "category": "Data",
        "color": "#3b82f6",
        "icon": "⫤",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Explode an array field into individual items for downstream nodes.",
        "fields": [
            {"name": "field", "label": "Array expression (e.g. {{ $json.orders }})", "kind": "text", "default": "{{ $json.items }}"},
        ],
    },
    {
        "type": "merge_items",
        "label": "Merge",
        "category": "Data",
        "color": "#6366f1",
        "icon": "⫣",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Combine items from multiple upstream branches, optionally deduplicating by key.",
        "fields": [
            {"name": "mode", "label": "Mode", "kind": "select", "options": ["append", "dedupe_by_key"], "default": "append"},
            {"name": "dedupe_key", "label": "Dedupe key (when mode = dedupe_by_key)", "kind": "text", "default": "id"},
        ],
    },
]

NODE_BY_TYPE: dict[str, dict[str, Any]] = {n["type"]: n for n in NODE_CATALOG}


def _parse_json_or(raw: Any, default: Any) -> Any:
    if isinstance(raw, (dict, list)):
        return raw
    if not isinstance(raw, str) or not raw.strip():
        return default
    return json.loads(raw)


def _eval_condition(left: Any, op: str, right: Any) -> bool:
    if op == "exists":
        return left is not None and left != ""
    if op in ("gt", "lt"):
        try:
            lf, rf = float(left), float(right)
            return lf > rf if op == "gt" else lf < rf
        except (TypeError, ValueError):
            return False
    if op == "equals":
        return str(left).strip().lower() == str(right).strip().lower()
    if op == "not_equals":
        return str(left).strip().lower() != str(right).strip().lower()
    if op == "contains":
        return str(right).lower() in str(left).lower()
    if op == "regex":
        return bool(re.search(str(right), str(left)))
    return False


def _safe_workspace_path(filename: str) -> Path:
    WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
    clean = Path(filename.strip() or "output.json").name
    return WORKSPACE_DIR / clean


async def execute_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets: dict[str, str],
    trigger_payload: dict[str, Any] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Execute one node and return a mapping of {output_port: [items...]}."""
    ntype = node["type"]
    cfg = node.get("config") or {}

    if ntype == "manual_trigger":
        if trigger_payload is not None:
            out = trigger_payload if isinstance(trigger_payload, list) else [trigger_payload]
            return {"main": [x if isinstance(x, dict) else {"value": x} for x in out]}
        parsed = _parse_json_or(cfg.get("payload", "{}"), {})
        out = parsed if isinstance(parsed, list) else [parsed]
        return {"main": [x if isinstance(x, dict) else {"value": x} for x in out]}

    if ntype == "webhook_trigger":
        if trigger_payload is not None:
            return {"main": [trigger_payload if isinstance(trigger_payload, dict) else {"body": trigger_payload}]}
        parsed = _parse_json_or(cfg.get("sample_payload", "{}"), {})
        return {"main": [parsed if isinstance(parsed, dict) else {"body": parsed}]}

    if ntype == "schedule_trigger":
        return {
            "main": [
                {
                    "scheduled_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                    "interval_seconds": float(cfg.get("interval_seconds", 60)),
                }
            ]
        }

    if ntype == "set_fields":
        keep = bool(cfg.get("keep_existing", True))
        raw_fields = _parse_json_or(cfg.get("fields", "{}"), {})
        out = []
        for item in items:
            resolved = resolve_value(raw_fields, item, node_outputs, secrets)
            merged = {**item, **resolved} if keep else dict(resolved)
            out.append(merged)
        return {"main": out}

    if ntype == "if_branch":
        op = str(cfg.get("operator", "gt"))
        trues, falses = [], []
        for item in items:
            left = resolve_value(cfg.get("left", ""), item, node_outputs, secrets)
            right = resolve_value(cfg.get("right", ""), item, node_outputs, secrets)
            if _eval_condition(left, op, right):
                trues.append(item)
            else:
                falses.append(item)
        return {"true": trues, "false": falses}

    if ntype == "switch":
        c0 = str(cfg.get("case_0", "")).strip()
        c1 = str(cfg.get("case_1", "")).strip()
        r0, r1, fb = [], [], []
        for item in items:
            val = str(resolve_value(cfg.get("value", ""), item, node_outputs, secrets)).strip()
            if val == c0:
                r0.append(item)
            elif val == c1:
                r1.append(item)
            else:
                fb.append(item)
        return {"route_0": r0, "route_1": r1, "fallback": fb}

    if ntype == "filter_items":
        op = str(cfg.get("operator", "equals"))
        kept = []
        for item in items:
            left = resolve_value(cfg.get("left", ""), item, node_outputs, secrets)
            right = resolve_value(cfg.get("right", ""), item, node_outputs, secrets)
            if _eval_condition(left, op, right):
                kept.append(item)
        return {"main": kept}

    if ntype == "delay":
        secs = min(max(float(cfg.get("seconds", 1)), 0.0), 30.0)
        await asyncio.sleep(secs)
        return {"main": items}

    if ntype == "http_request":
        method = str(cfg.get("method", "GET")).upper()
        timeout = min(max(float(cfg.get("timeout", 15)), 1.0), 60.0)
        out = []
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            for item in items:
                url = str(resolve_value(cfg.get("url", ""), item, node_outputs, secrets)).strip()
                if not url:
                    raise ValueError("HTTP Request node requires a URL")
                headers = resolve_value(_parse_json_or(cfg.get("headers", "{}"), {}), item, node_outputs, secrets)
                raw_body = cfg.get("body", "")
                json_body = None
                if isinstance(raw_body, str) and raw_body.strip():
                    json_body = resolve_value(_parse_json_or(raw_body, {}), item, node_outputs, secrets)
                elif isinstance(raw_body, (dict, list)):
                    json_body = resolve_value(raw_body, item, node_outputs, secrets)
                resp = await client.request(method, url, headers=headers, json=json_body)
                try:
                    data = resp.json()
                except ValueError:
                    data = resp.text[:4000]
                out.append(
                    {
                        "status_code": resp.status_code,
                        "ok": 200 <= resp.status_code < 300,
                        "url": str(resp.url),
                        "data": data,
                    }
                )
        return {"main": out}

    if ntype == "code_python":
        code = str(cfg.get("code", "result = items"))
        safe_builtins = {
            "len": len, "min": min, "max": max, "sum": sum, "round": round,
            "abs": abs, "int": int, "float": float, "str": str, "bool": bool,
            "list": list, "dict": dict, "set": set, "tuple": tuple,
            "sorted": sorted, "enumerate": enumerate, "zip": zip, "range": range,
            "any": any, "all": all, "isinstance": isinstance,
        }
        ns: dict[str, Any] = {
            "__builtins__": safe_builtins,
            "items": [dict(i) for i in items],
            "item": dict(items[0]) if items else {},
            "json": json,
            "math": math,
            "re": re,
            "datetime": datetime,
            "result": None,
        }
        exec(compile(code, "<flowforge:code_python>", "exec"), ns, ns)
        res = ns.get("result")
        if res is None:
            res = ns["items"]
        if isinstance(res, dict):
            return {"main": [res]}
        if isinstance(res, list):
            return {"main": [x if isinstance(x, dict) else {"value": x} for x in res]}
        return {"main": [{"value": res}]}

    if ntype == "file_io":
        op = str(cfg.get("operation", "write_json"))
        path = _safe_workspace_path(str(cfg.get("filename", "output.json")))
        if op == "write_json":
            path.write_text(json.dumps(items, indent=2), encoding="utf-8")
            return {"main": [{"written": str(path), "count": len(items), "bytes": path.stat().st_size}]}
        if op == "read_json":
            if not path.exists():
                raise FileNotFoundError(f"Workspace file not found: {path.name}")
            data = json.loads(path.read_text(encoding="utf-8"))
            out = data if isinstance(data, list) else [data]
            return {"main": [x if isinstance(x, dict) else {"value": x} for x in out]}
        if op == "append_line":
            lines = []
            for item in items:
                line = str(resolve_value(cfg.get("content", "{{ $json }}"), item, node_outputs, secrets))
                lines.append(line)
            with path.open("a", encoding="utf-8") as f:
                for line in lines:
                    f.write(line + "\n")
            return {"main": [{"appended": str(path), "lines": len(lines)}]}
        raise ValueError(f"Unknown file_io operation: {op}")

    if ntype == "ai_llm":
        provider = str(cfg.get("provider", "gemini"))
        model = str(cfg.get("model", "gemini-2.5-flash")).strip()
        out = []
        async with httpx.AsyncClient(timeout=45.0) as client:
            for item in items:
                api_key = str(resolve_value(cfg.get("api_key", ""), item, node_outputs, secrets)).strip()
                if not api_key:
                    raise ValueError(
                        "AI / LLM node needs an API key. Add GEMINI_API_KEY (or OPENAI_API_KEY) "
                        "in the Secrets Vault or paste a key in the node config."
                    )
                sys_prompt = str(resolve_value(cfg.get("system_prompt", ""), item, node_outputs, secrets))
                user_prompt = str(resolve_value(cfg.get("prompt", ""), item, node_outputs, secrets))

                if provider == "gemini":
                    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
                    payload: dict[str, Any] = {
                        "contents": [{"role": "user", "parts": [{"text": user_prompt}]}],
                    }
                    if sys_prompt:
                        payload["systemInstruction"] = {"parts": [{"text": sys_prompt}]}
                    resp = await client.post(url, headers={"x-goog-api-key": api_key}, json=payload)
                    resp.raise_for_status()
                    body = resp.json()
                    text = body["candidates"][0]["content"]["parts"][0]["text"]
                else:
                    base_url = str(cfg.get("base_url", "https://api.openai.com/v1")).rstrip("/")
                    msgs = []
                    if sys_prompt:
                        msgs.append({"role": "system", "content": sys_prompt})
                    msgs.append({"role": "user", "content": user_prompt})
                    resp = await client.post(
                        f"{base_url}/chat/completions",
                        headers={"Authorization": f"Bearer {api_key}"},
                        json={"model": model, "messages": msgs},
                    )
                    resp.raise_for_status()
                    body = resp.json()
                    text = body["choices"][0]["message"]["content"]

                out.append({**item, "llm_response": text.strip(), "llm_model": model})
        return {"main": out}

    if ntype == "split_out":
        out = []
        expr = cfg.get("field", "{{ $json.items }}")
        for item in items:
            arr = resolve_value(expr, item, node_outputs, secrets)
            if isinstance(arr, list):
                for elem in arr:
                    out.append(elem if isinstance(elem, dict) else {"value": elem})
            elif arr is not None:
                out.append(arr if isinstance(arr, dict) else {"value": arr})
        return {"main": out}

    if ntype == "merge_items":
        mode = str(cfg.get("mode", "append"))
        if mode == "dedupe_by_key":
            key = str(cfg.get("dedupe_key", "id")).strip()
            seen: set[str] = set()
            out = []
            for item in items:
                val = str(item.get(key)) if key and key in item else json.dumps(item, sort_keys=True)
                if val not in seen:
                    seen.add(val)
                    out.append(item)
            return {"main": out}
        return {"main": list(items)}

    if ntype == "sql_query":
        db_path = _safe_workspace_path(str(cfg.get("db_file", "ops_log.db")))
        setup_sql = str(cfg.get("setup_sql") or "").strip()
        query = str(cfg.get("query") or "").strip()
        if not query:
            raise ValueError("SQLite Query node requires a SQL statement")
        raw_params = _parse_json_or(cfg.get("params", "[]"), [])
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        try:
            if setup_sql:
                conn.executescript(setup_sql)
            out = []
            is_select = query.lstrip().upper().startswith(("SELECT", "PRAGMA", "WITH"))
            for item in items:
                resolved_params = resolve_value(raw_params, item, node_outputs, secrets)
                if not isinstance(resolved_params, list):
                    resolved_params = [resolved_params]
                cur = conn.execute(query, tuple(resolved_params))
                if is_select:
                    for row in cur.fetchall():
                        out.append(dict(row))
                else:
                    out.append({**item, "sql_rowcount": cur.rowcount, "sql_db": db_path.name})
            conn.commit()
            return {"main": out}
        finally:
            conn.close()

    if ntype == "notify_webhook":
        channel = str(cfg.get("channel", "discord"))
        out = []
        async with httpx.AsyncClient(timeout=15.0) as client:
            for item in items:
                url = str(resolve_value(cfg.get("webhook_url", ""), item, node_outputs, secrets)).strip()
                if not url:
                    raise ValueError("Notify node requires a webhook_url (or secret)")
                msg = str(resolve_value(cfg.get("message", ""), item, node_outputs, secrets))
                if channel == "discord":
                    body = {"content": msg}
                elif channel == "slack":
                    body = {"text": msg}
                else:
                    body = {"message": msg, "item": item}
                resp = await client.post(url, json=body)
                resp.raise_for_status()
                out.append({**item, "notified": True, "channel": channel, "status_code": resp.status_code})
        return {"main": out}

    raise ValueError(f"Unknown node type: {ntype}")
