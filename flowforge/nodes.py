"""Built-in FlowForge node catalog (20 built-ins) + auto-loaded plugins + async executors."""

from __future__ import annotations

import ast
import asyncio
import base64
import csv
import datetime
import io
import json
import math
import operator
import re
import secrets as py_secrets
import sqlite3
import sys
import time
import zipfile
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

from flowforge.agent import execute_ai_agent_node
from flowforge.binary import resolve_binary_ref, save_binary
from flowforge.doc_sql_nodes import DOC_SQL_NODE_SPECS, DOC_SQL_NODE_TYPES, execute_doc_sql_node
from flowforge.email_triggers import EMAIL_TRIGGER_SPECS, EMAIL_TRIGGER_TYPES, execute_email_trigger_node
from flowforge.engine_v2 import PARALLEL_MAP_NODE_SPEC, execute_concurrent_batch_loop, execute_parallel_map_node
from flowforge.expressions import resolve_value
from flowforge.extract import verify_extraction
from flowforge.finance import FINANCE_NODE_SPECS, FINANCE_NODE_TYPES, execute_finance_node
from flowforge.guardrails import GUARDRAILS_NODE_SPEC, execute_guardrails_node
from flowforge.integrations import INTEGRATION_NODE_SPECS, INTEGRATION_TYPES, execute_integration_node
from flowforge.llm import call_llm_unified, call_llm_with_fallbacks
from flowforge.platform_nodes import PLATFORM_NODE_SPECS, PLATFORM_NODE_TYPES, execute_platform_node
from flowforge.plugins import load_plugins
from flowforge.rag import RAG_NODE_SPECS, RAG_TYPES, execute_rag_node
from flowforge.rate_limit import acquire_credential_slot
from flowforge.tools import execute_allowlisted_tool, load_tools_allowlist
from flowforge.transforms import TRANSFORM_NODE_SPECS, TRANSFORM_TYPES, execute_transform_node
from flowforge.v2_nodes import V2_NODE_SPECS, V2_NODE_TYPES, execute_v2_node

LLM_PROVIDERS = ["ollama", "litellm", "bedrock", "gemini", "anthropic", "openai", "azure_openai", "groq", "openai_compatible"]

WORKSPACE_DIR = Path(__file__).resolve().parent.parent / "data" / "workspace"


class PauseExecution(Exception):
    """Control-flow signal raised by Wait / Human Approval nodes to checkpoint & pause a run (E5)."""

    def __init__(self, wait_info: dict[str, Any]) -> None:
        self.wait_info = wait_info
        super().__init__(f"Execution paused ({wait_info.get('mode', 'wait')})")

# --- S2: Strict AST-only safe arithmetic evaluator for AI Agent python_eval ---
_SAFE_BINOPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
    ast.Pow: operator.pow,
}
_SAFE_UNARY = {ast.UAdd: operator.pos, ast.USub: operator.neg}
_SAFE_MATH_FUNCS = {"round": round, "min": min, "max": max, "abs": abs, "sum": sum}


def safe_eval_arithmetic(expr: str) -> int | float:
    """Evaluate strictly numeric arithmetic via Python's AST (no attributes, names, or imports)."""
    raw = str(expr or "").strip()
    if not raw or len(raw) > 500:
        raise ValueError("Empty or overly long arithmetic expression")
    try:
        tree = ast.parse(raw, mode="eval")
    except SyntaxError as exc:
        raise ValueError(f"Invalid arithmetic syntax: {exc.msg}") from exc

    def _eval_node(node: ast.AST) -> Any:
        if isinstance(node, ast.Expression):
            return _eval_node(node.body)
        if isinstance(node, ast.Constant):
            if isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
                return node.value
            raise ValueError(f"Only numeric constants allowed, got {type(node.value).__name__}")
        if isinstance(node, ast.UnaryOp) and type(node.op) in _SAFE_UNARY:
            return _SAFE_UNARY[type(node.op)](_eval_node(node.operand))
        if isinstance(node, ast.BinOp) and type(node.op) in _SAFE_BINOPS:
            left = _eval_node(node.left)
            right = _eval_node(node.right)
            if isinstance(node.op, ast.Pow) and abs(right) > 100:
                raise ValueError("Exponent magnitude capped at 100")
            return _SAFE_BINOPS[type(node.op)](left, right)
        if isinstance(node, (ast.List, ast.Tuple)):
            return [_eval_node(el) for el in node.elts]
        if isinstance(node, ast.Call):
            if not isinstance(node.func, ast.Name) or node.func.id not in _SAFE_MATH_FUNCS:
                raise ValueError("Only round, min, max, abs, and sum calls are allowed")
            if node.keywords:
                raise ValueError("Keyword arguments are not allowed in python_eval")
            args = [_eval_node(a) for a in node.args]
            return _SAFE_MATH_FUNCS[node.func.id](*args)
        raise ValueError(f"Disallowed syntax in python_eval: {type(node).__name__}")

    result = _eval_node(tree)
    if not isinstance(result, (int, float)) or isinstance(result, bool):
        raise ValueError("Arithmetic expression must evaluate to a number")
    return result


# --- S3: Subprocess runner for Python Code node (real timeout + POSIX memory cap) ---
_PY_CHILD_RUNNER = r"""
import datetime, json, math, re, sys
try:
    import resource
    limit_mb = int(sys.argv[1]) if len(sys.argv) > 1 else 512
    if limit_mb > 0:
        cap = limit_mb * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (cap, cap))
except Exception:
    pass

payload = json.loads(sys.stdin.read())
items = payload["items"]
ns = {
    "items": [dict(i) for i in items],
    "item": dict(items[0]) if items else {},
    "json": json,
    "math": math,
    "re": re,
    "datetime": datetime,
    "result": None,
}
try:
    exec(compile(payload["code"], "<flowforge:code_python>", "exec"), ns, ns)
    res = ns.get("result")
    if res is None:
        res = ns["items"]
    sys.stdout.write(json.dumps({"ok": True, "result": res}, default=str))
except Exception as exc:
    sys.stdout.write(json.dumps({"ok": False, "error": f"{type(exc).__name__}: {exc}"}))
"""


async def _run_python_subprocess(code: str, items: list[dict[str, Any]], timeout_s: float = 30.0, memory_mb: int = 512) -> Any:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        _PY_CHILD_RUNNER,
        str(memory_mb),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    raw_in = json.dumps({"code": code, "items": items}, default=str).encode("utf-8")
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(raw_in), timeout=timeout_s)
    except asyncio.TimeoutError as exc:
        try:
            proc.kill()
            await proc.wait()
        except Exception:
            pass
        raise TimeoutError(f"Python Code node timed out after {timeout_s:g}s") from exc

    text = stdout.decode("utf-8", errors="replace").strip()
    if not text:
        err = stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(err or f"Python child process exited with code {proc.returncode}")
    parsed = json.loads(text)
    if not parsed.get("ok"):
        raise RuntimeError(parsed.get("error") or "Python Code node failed")
    return parsed["result"]

BUILTIN_NODES: list[dict[str, Any]] = [
    # --- Triggers ---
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
        "description": "Trigger via live HTTP POST to /webhook/<workflow_id>. Requires webhook_secret (or explicit public=true).",
        "fields": [
            {"name": "sample_payload", "label": "Sample payload (for manual test runs & MCP inputSchema)", "kind": "json", "default": '{"event": "invoice.created", "amount": 4200, "customer": "Acme Logistics"}'},
            {"name": "allowed_methods", "label": "Allowed HTTP methods (default POST only)", "kind": "select", "options": ["POST", "POST,PUT", "GET,POST", "ANY"], "default": "POST"},
            {"name": "webhook_secret", "label": "Auth secret (required by default — X-Webhook-Secret, Bearer, or HMAC-SHA256)", "kind": "text", "default": ""},
            {"name": "public", "label": "Allow unauthenticated public access (not recommended)", "kind": "boolean", "default": False},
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
        "description": "Run automatically on a 5-field cron expression, business-calendar rule (SA holidays), or fixed interval when active.",
        "fields": [
            {"name": "cron", "label": "Cron expression (optional, e.g. */5 * * * *)", "kind": "text", "default": ""},
            {"name": "business_calendar", "label": "Finance business-calendar rule (e.g. 'business day 3 of each month', 'last business day of the quarter', 'T+2')", "kind": "text", "default": ""},
            {"name": "extra_closures", "label": "Firm extra closure dates (comma-separated YYYY-MM-DD)", "kind": "text", "default": ""},
            {"name": "interval_seconds", "label": "Fallback interval (seconds)", "kind": "number", "default": 60},
        ],
    },
    # --- Actions & Integrations ---
    {
        "type": "http_request",
        "label": "HTTP Request",
        "category": "Actions",
        "color": "#38bdf8",
        "icon": "🌐",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Call any REST API with expressions, typed credentials (Bearer/Basic/OAuth2), and retries.",
        "fields": [
            {"name": "method", "label": "Method", "kind": "select", "options": ["GET", "POST", "PUT", "PATCH", "DELETE"], "default": "GET"},
            {"name": "url", "label": "URL", "kind": "text", "default": "https://api.coinbase.com/v2/exchange-rates?currency=USD"},
            {"name": "credential", "label": "Credential name or ID (optional — auto-injects auth header)", "kind": "text", "default": ""},
            {"name": "headers", "label": "Headers (JSON)", "kind": "json", "default": "{}"},
            {"name": "body", "label": "JSON Body (optional)", "kind": "json", "default": ""},
            {"name": "response_format", "label": "Response Format", "kind": "select", "options": ["auto", "binary"], "default": "auto"},
            {"name": "upload_binary_property", "label": "Upload binary property (optional, e.g. data)", "kind": "text", "default": ""},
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
        "outputs": ["main", "error"],
        "description": "Unified model layer (Ollama local, Gemini, Anthropic, OpenAI, Azure, OpenAI-compat) with token & cost telemetry.",
        "fields": [
            {"name": "provider", "label": "Provider", "kind": "select", "options": LLM_PROVIDERS, "default": "ollama"},
            {"name": "model", "label": "Model (e.g. llama3.2, gemini-2.5-flash, claude-3-5-sonnet, gpt-4o-mini)", "kind": "text", "default": "llama3.2"},
            {"name": "api_key", "label": "API Key (leave blank for Ollama; or {{ $secret.KEY }})", "kind": "text", "default": ""},
            {"name": "base_url", "label": "Base URL (optional — Ollama default http://127.0.0.1:11434)", "kind": "text", "default": ""},
            {"name": "system_prompt", "label": "System prompt", "kind": "textarea", "default": "You are a concise operations assistant. Respond clearly."},
            {"name": "prompt", "label": "User prompt", "kind": "textarea", "default": "Summarize this event in one sentence: {{ $json }}"},
            {"name": "json_mode", "label": "Parse response as JSON", "kind": "boolean", "default": False},
            {"name": "fallback_models", "label": "Fallback models (optional, e.g. ollama/llama3.2, anthropic/claude-3-5-haiku)", "kind": "text", "default": ""},
            {"name": "retries", "label": "Retries on 429/503 (0-5)", "kind": "number", "default": 2},
        ],
    },
    {
        "type": "ai_agent",
        "label": "AI Agent (Tools + Memory)",
        "category": "Actions",
        "color": "#c084fc",
        "icon": "🤖",
        "inputs": ["main"],
        "outputs": ["main", "approval_required", "error"],
        "description": "Native function-calling agent with SQLite session memory, sub-workflow & MCP tools, cost budgets, and human-approval gating for side effects.",
        "fields": [
            {"name": "provider", "label": "Provider", "kind": "select", "options": LLM_PROVIDERS, "default": "ollama"},
            {"name": "model", "label": "Model", "kind": "text", "default": "llama3.2"},
            {"name": "api_key", "label": "API Key (blank for Ollama; or {{ $secret.KEY }})", "kind": "text", "default": ""},
            {"name": "base_url", "label": "Base URL (optional)", "kind": "text", "default": ""},
            {"name": "system_prompt", "label": "System prompt", "kind": "textarea", "default": "You are a FlowForge AI Agent. Use function tools when needed and return a clear final answer."},
            {"name": "goal", "label": "Agent objective (supports {{ $json... }})", "kind": "textarea", "default": "Analyze this payload and return a concise JSON decision: {{ $json }}"},
            {"name": "session_id", "label": "SQLite Memory session_id (blank = stateless)", "kind": "text", "default": ""},
            {"name": "memory_window", "label": "Memory window (prior turns)", "kind": "number", "default": 10},
            {"name": "workflow_tools", "label": "Sub-workflow tools JSON ([{name, workflow_id, description, side_effects}])", "kind": "json", "default": "[]"},
            {"name": "mcp_server_url", "label": "Optional MCP server URL to expose tools", "kind": "text", "default": ""},
            {"name": "max_steps", "label": "Max tool steps (1-10)", "kind": "number", "default": 5},
            {"name": "max_cost_usd", "label": "Cost budget cap (USD)", "kind": "number", "default": 0.5},
            {"name": "require_approval_for_side_effects", "label": "Gate side-effect tools behind Human Approval", "kind": "boolean", "default": True},
            {"name": "side_effect_gate_mode", "label": "Side-effect gate mode", "kind": "select", "options": ["pause", "route"], "default": "pause"},
            {"name": "allowed_domains", "label": "http_get allowed domains (comma-separated, blank = any)", "kind": "text", "default": ""},
        ],
    },
    {
        "type": "structured_extract",
        "label": "Structured Extract (Checked)",
        "category": "Actions",
        "color": "#e879f9",
        "icon": "✓",
        "inputs": ["main"],
        "outputs": ["auto", "review"],
        "description": "Extract schema fields + verbatim quotes, verify quotes & arithmetic rules in code, and route to auto or review.",
        "fields": [
            {"name": "provider", "label": "Provider", "kind": "select", "options": LLM_PROVIDERS, "default": "ollama"},
            {"name": "model", "label": "Model", "kind": "text", "default": "llama3.2"},
            {"name": "api_key", "label": "API Key (blank for Ollama)", "kind": "text", "default": ""},
            {"name": "base_url", "label": "Base URL (optional)", "kind": "text", "default": ""},
            {"name": "text_source", "label": "Document text expression (or attaches binary.data PDF/DOCX)", "kind": "textarea", "default": "{{ $json.text }}"},
            {"name": "schema_fields", "label": "Schema fields (JSON list)", "kind": "json", "default": '[{"name": "supplier", "type": "string", "required": true}, {"name": "subtotal", "type": "number", "required": true}, {"name": "vat", "type": "number", "required": true}, {"name": "total", "type": "number", "required": true}]'},
            {"name": "arithmetic_rules", "label": "Arithmetic rules (one per line, e.g. subtotal + vat == total)", "kind": "textarea", "default": "subtotal + vat == total"},
            {"name": "retry_on_invalid", "label": "Retry LLM once with failed check feedback", "kind": "boolean", "default": True},
            {"name": "pre_extracted_json", "label": "Optional pre-extracted JSON ({fields, quotes}) to verify deterministically without LLM call", "kind": "json", "default": ""},
        ],
    },
    {
        "type": "respond_webhook",
        "label": "Respond to Webhook",
        "category": "Actions",
        "color": "#fb923c",
        "icon": "↩",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Set the HTTP status code, headers, and response body returned to the webhook caller.",
        "fields": [
            {"name": "status_code", "label": "HTTP Status Code", "kind": "number", "default": 200},
            {"name": "headers", "label": "Response Headers (JSON)", "kind": "json", "default": '{"Content-Type": "application/json"}'},
            {"name": "body", "label": "Response Body (JSON or expression)", "kind": "json", "default": '{"ok": true}'},
        ],
    },
    {
        "type": "notify_webhook",
        "label": "Notify (Slack/Discord)",
        "category": "Actions",
        "color": "#8b5cf6",
        "icon": "🔔",
        "inputs": ["main"],
        "outputs": ["main", "error"],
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
        "outputs": ["main", "error"],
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
        "outputs": ["main", "error"],
        "description": "Runs Python with full access to this machine (child process with timeout).",
        "fields": [
            {"name": "code", "label": "Python snippet — runs with full machine access (input: `items`, set `result`)", "kind": "code", "default": "result = [{**it, 'processed': True} for it in items]"},
            {"name": "timeout_s", "label": "Timeout (seconds, default 30)", "kind": "number", "default": 30},
        ],
    },
    {
        "type": "file_io",
        "label": "Read / Write File",
        "category": "Actions",
        "color": "#14b8a6",
        "icon": "📄",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Read or write JSON, text, or binary files inside data/workspace/.",
        "fields": [
            {"name": "operation", "label": "Operation", "kind": "select", "options": ["write_json", "read_json", "append_line", "read_binary", "write_binary"], "default": "write_json"},
            {"name": "filename", "label": "Filename (inside data/workspace)", "kind": "text", "default": "output.json"},
            {"name": "binary_property", "label": "Binary property (for read_binary/write_binary)", "kind": "text", "default": "data"},
            {"name": "content", "label": "Line content (for append_line)", "kind": "text", "default": "{{ $now }} | {{ $json }}"},
        ],
    },
    {
        "type": "run_tool",
        "label": "Run Tool (Allowlist)",
        "category": "Actions",
        "color": "#f59e0b",
        "icon": "🛠",
        "inputs": ["main"],
        "outputs": ["ok", "warn", "blocked", "error"],
        "description": "Execute an allowlisted CLI tool from tools.toml with 0=ok / 1=warn / 2=blocked routing.",
        "fields": [
            {"name": "tool_name", "label": "Allowlisted tool name (from tools.toml)", "kind": "text", "default": "data_quality_monitor"},
            {"name": "timeout_s", "label": "Timeout override (seconds)", "kind": "number", "default": 30},
        ],
    },
    {
        "type": "mcp_client",
        "label": "MCP Client (Tools)",
        "category": "Actions",
        "color": "#38bdf8",
        "icon": "🔌",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Connect to an MCP JSON-RPC HTTP server to list available tools or invoke a tool.",
        "fields": [
            {"name": "server_url", "label": "MCP Server URL (e.g. http://127.0.0.1:8600/mcp)", "kind": "text", "default": "http://127.0.0.1:8600/mcp"},
            {"name": "operation", "label": "Operation", "kind": "select", "options": ["list_tools", "call_tool"], "default": "list_tools"},
            {"name": "tool_name", "label": "Tool name (for call_tool)", "kind": "text", "default": ""},
            {"name": "arguments", "label": "Tool arguments JSON (for call_tool)", "kind": "json", "default": "{}"},
        ],
    },
    # --- Logic & Flow Control ---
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
        "type": "sub_workflow",
        "label": "Execute Sub-Workflow",
        "category": "Logic",
        "color": "#e879f9",
        "icon": "⧉",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Invoke another saved FlowForge workflow as a reusable component (max depth 5).",
        "fields": [
            {"name": "workflow_id", "label": "Target Workflow ID", "kind": "text", "default": "wf_webhook_triage"},
        ],
    },
    {
        "type": "loop_paginate",
        "label": "Loop / Paginate",
        "category": "Logic",
        "color": "#fb7185",
        "icon": "↻",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Bounded pagination loop or concurrent batch loop region (E10) with batch size, concurrency, delay & optional sub-workflow body.",
        "fields": [
            {"name": "mode", "label": "Mode", "kind": "select", "options": ["http_pages", "chunk_batches"], "default": "chunk_batches"},
            {"name": "url_template", "label": "URL template with {page} (http_pages mode)", "kind": "text", "default": "https://jsonplaceholder.typicode.com/posts?_page={page}&_limit=3"},
            {"name": "max_pages", "label": "Max pages / batches (1-1000)", "kind": "number", "default": 50},
            {"name": "batch_size", "label": "Items per batch (chunk_batches mode)", "kind": "number", "default": 50},
            {"name": "concurrency", "label": "Max batches in flight (1-32)", "kind": "number", "default": 4},
            {"name": "delay_ms", "label": "Optional delay between batches (ms)", "kind": "number", "default": 0},
            {"name": "sub_workflow_id", "label": "Optional loop-body sub-workflow ID", "kind": "text", "default": ""},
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
        "description": "Pause in-memory for N seconds (max 30s). Use Wait / Resume for durable pauses.",
        "fields": [
            {"name": "seconds", "label": "Seconds", "kind": "number", "default": 1},
        ],
    },
    {
        "type": "wait_resume",
        "label": "Wait / Resume",
        "category": "Logic",
        "color": "#818cf8",
        "icon": "⏸",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Durable pause (survives restarts): wait for a duration, until a date, webhook callback, or form submission.",
        "fields": [
            {"name": "mode", "label": "Wait Mode", "kind": "select", "options": ["callback", "duration", "until_date", "form"], "default": "callback"},
            {"name": "seconds", "label": "Wait seconds (duration mode)", "kind": "number", "default": 60},
            {"name": "until_iso", "label": "Resume at ISO UTC datetime (until_date mode)", "kind": "text", "default": "{{ $date($now).plus(minutes=5).iso() }}"},
            {"name": "title", "label": "Form title (form mode)", "kind": "text", "default": "Provide Additional Details"},
            {"name": "summary", "label": "Instructions / summary", "kind": "textarea", "default": "Item: {{ $json }}"},
            {"name": "form_fields", "label": "Form fields (comma-separated, form mode)", "kind": "text", "default": "comment,reference"},
        ],
    },
    {
        "type": "human_approval",
        "label": "Human Approval",
        "category": "Logic",
        "color": "#f59e0b",
        "icon": "✋",
        "inputs": ["main"],
        "outputs": ["approved", "rejected"],
        "description": "Four-eyes sign-off with edit-before-approve, SLA timers, and durable escalation (survives restarts).",
        "fields": [
            {"name": "title", "label": "Approval Title", "kind": "text", "default": "Approval Required: {{ $json.invoice_id }}"},
            {"name": "summary", "label": "Details shown to approver", "kind": "textarea", "default": "Vendor: {{ $json.vendor }} | Amount: {{ $json.amount }}"},
            {"name": "approver_hint", "label": "Expected approver / role (optional)", "kind": "text", "default": "Finance Manager"},
            {"name": "required_approvers", "label": "Distinct approvers required (set 2 for four-eyes)", "kind": "number", "default": 1},
            {"name": "started_by", "label": "Initiator / requester expression (cannot self-approve when four-eyes)", "kind": "text", "default": "{{ $json.started_by }}"},
            {"name": "editable_fields", "label": "Comma-separated fields editable before approve (optional)", "kind": "text", "default": ""},
            {"name": "sla_minutes", "label": "SLA deadline in minutes (0 = none)", "kind": "number", "default": 0},
            {"name": "escalation_minutes", "label": "Escalation timeout in minutes (0 = none)", "kind": "number", "default": 0},
            {"name": "escalation_action", "label": "Action on escalation timeout", "kind": "select", "options": ["none", "auto_reject", "notify_escalate"], "default": "none"},
        ],
    },
    # --- Data Transformation ---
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
    {
        "type": "extract_file",
        "label": "Extract from File",
        "category": "Data",
        "color": "#2dd4bf",
        "icon": "📑",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Extract text or rows from binary attachments (PDF, XLSX, DOCX, CSV, JSON).",
        "fields": [
            {"name": "binary_property", "label": "Binary property name", "kind": "text", "default": "data"},
            {"name": "format", "label": "Format", "kind": "select", "options": ["auto", "pdf", "xlsx", "docx", "csv", "json", "text"], "default": "auto"},
        ],
    },
    {
        "type": "convert_to_file",
        "label": "Convert to File",
        "category": "Data",
        "color": "#34d399",
        "icon": "💾",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Convert JSON items into a downloadable binary file (CSV, XLSX, JSON, or text).",
        "fields": [
            {"name": "format", "label": "Output format", "kind": "select", "options": ["csv", "xlsx", "json", "text"], "default": "csv"},
            {"name": "file_name", "label": "Output filename", "kind": "text", "default": "export.csv"},
            {"name": "binary_property", "label": "Binary property name", "kind": "text", "default": "data"},
            {"name": "text_field", "label": "Field to write (text format only)", "kind": "text", "default": "text"},
        ],
    },
    {
        "type": "compress_zip",
        "label": "Compress / Zip",
        "category": "Data",
        "color": "#a78bfa",
        "icon": "🗜",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Zip binary attachments into an archive or unzip an archive into individual binary files.",
        "fields": [
            {"name": "operation", "label": "Operation", "kind": "select", "options": ["zip", "unzip"], "default": "zip"},
            {"name": "file_name", "label": "Archive filename (zip mode)", "kind": "text", "default": "bundle.zip"},
            {"name": "binary_property", "label": "Binary property name", "kind": "text", "default": "data"},
        ],
    },
]

_PLUGIN_SPECS, _PLUGIN_HANDLERS = load_plugins()
NODE_CATALOG: list[dict[str, Any]] = (
    BUILTIN_NODES
    + EMAIL_TRIGGER_SPECS
    + V2_NODE_SPECS
    + DOC_SQL_NODE_SPECS
    + PLATFORM_NODE_SPECS
    + [PARALLEL_MAP_NODE_SPEC, GUARDRAILS_NODE_SPEC]
    + FINANCE_NODE_SPECS
    + RAG_NODE_SPECS
    + INTEGRATION_NODE_SPECS
    + TRANSFORM_NODE_SPECS
    + _PLUGIN_SPECS
)
NODE_BY_TYPE: dict[str, dict[str, Any]] = {n["type"]: n for n in NODE_CATALOG}


def reload_plugins() -> list[dict[str, Any]]:
    global _PLUGIN_SPECS, _PLUGIN_HANDLERS, NODE_CATALOG, NODE_BY_TYPE
    _PLUGIN_SPECS, _PLUGIN_HANDLERS = load_plugins()
    NODE_CATALOG = (
        BUILTIN_NODES
        + EMAIL_TRIGGER_SPECS
        + V2_NODE_SPECS
        + DOC_SQL_NODE_SPECS
        + PLATFORM_NODE_SPECS
        + [PARALLEL_MAP_NODE_SPEC, GUARDRAILS_NODE_SPEC]
        + FINANCE_NODE_SPECS
        + RAG_NODE_SPECS
        + INTEGRATION_NODE_SPECS
        + TRANSFORM_NODE_SPECS
        + _PLUGIN_SPECS
    )
    NODE_BY_TYPE = {n["type"]: n for n in NODE_CATALOG}
    return NODE_CATALOG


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


async def _apply_credential_headers(cred_ref: str, headers: dict[str, Any], store: Any) -> dict[str, Any]:
    """Inject auth headers from a typed credential profile (with OAuth2 auto-refresh)."""
    if not cred_ref or store is None:
        return headers
    cred = store.get_credential(cred_ref)
    if not cred:
        raise ValueError(f"Credential not found: {cred_ref}")
    out = dict(headers)
    kind = cred["kind"]
    data = cred["data"]
    # E14: Per-credential rate limit (queues instead of failing)
    rps = float(data.get("rate_limit_rps") or 0)
    rpd = int(data.get("rate_limit_rpd") or 0)
    if rps > 0 or rpd > 0:
        await acquire_credential_slot(store, cred["id"], rps=rps, rpd=rpd)
    if kind == "bearer":
        out["Authorization"] = f"Bearer {data.get('token', '')}"
    elif kind == "basic":
        pair = f"{data.get('username', '')}:{data.get('password', '')}".encode("utf-8")
        out["Authorization"] = f"Basic {base64.b64encode(pair).decode('ascii')}"
    elif kind == "api_key_header":
        hname = str(data.get("header_name") or "X-API-Key")
        out[hname] = str(data.get("api_key") or "")
    elif kind == "oauth2":
        access = str(data.get("access_token") or "")
        expires_at = float(data.get("expires_at") or 0)
        if (not access or (expires_at and time.time() >= expires_at - 30)) and data.get("token_url") and data.get("refresh_token"):
            async with httpx.AsyncClient(timeout=20.0) as client:
                r = await client.post(
                    str(data["token_url"]),
                    data={
                        "grant_type": "refresh_token",
                        "refresh_token": data["refresh_token"],
                        "client_id": data.get("client_id", ""),
                        "client_secret": data.get("client_secret", ""),
                    },
                )
                r.raise_for_status()
                tok = r.json()
                access = tok["access_token"]
                data["access_token"] = access
                if tok.get("expires_in"):
                    data["expires_at"] = time.time() + float(tok["expires_in"])
                store.save_credential(cred["name"], "oauth2", data, cred_id=cred["id"])
        out["Authorization"] = f"Bearer {access}"
    return out


async def _call_llm(provider: str, model: str, api_key: str, base_url: str, system_prompt: str, user_prompt: str) -> str:
    async with httpx.AsyncClient(timeout=45.0) as client:
        if provider == "gemini":
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
            payload: dict[str, Any] = {"contents": [{"role": "user", "parts": [{"text": user_prompt}]}]}
            if system_prompt:
                payload["systemInstruction"] = {"parts": [{"text": system_prompt}]}
            resp = await client.post(url, headers={"x-goog-api-key": api_key}, json=payload)
            resp.raise_for_status()
            return resp.json()["candidates"][0]["content"]["parts"][0]["text"].strip()

        base = (base_url or "https://api.openai.com/v1").rstrip("/")
        msgs = []
        if system_prompt:
            msgs.append({"role": "system", "content": system_prompt})
        msgs.append({"role": "user", "content": user_prompt})
        resp = await client.post(
            f"{base}/chat/completions",
            headers={"Authorization": f"Bearer {api_key}"},
            json={"model": model, "messages": msgs},
        )
        resp.raise_for_status()
        return resp.json()["choices"][0]["message"]["content"].strip()


def _is_side_effect_node(ntype: str, cfg: dict[str, Any]) -> bool:
    if ntype in ("notify_webhook", "smtp_send"):
        return True
    if ntype == "http_request" and str(cfg.get("method", "GET")).upper() in ("POST", "PUT", "PATCH", "DELETE"):
        return True
    if ntype == "file_io" and str(cfg.get("operation", "write_json")) in ("write_json", "append_line", "write_binary"):
        return True
    if ntype in ("sql_query", "db_query"):
        q = str(cfg.get("query") or "").strip().upper()
        return bool(q and not q.startswith(("SELECT", "PRAGMA", "WITH")))
    if ntype == "ms_graph" and str(cfg.get("operation") or "") in (
        "outlook_send_mail",
        "teams_post_message",
        "onedrive_upload_file",
        "sharepoint_upload_file",
        "excel_append_row",
    ):
        return True
    if ntype == "google_workspace" and str(cfg.get("operation") or "") in ("gmail_send_message", "sheets_append_row"):
        return True
    if ntype == "sftp_transfer" and str(cfg.get("operation") or "").lower() == "upload":
        return True
    if ntype == "run_tool":
        tspec = load_tools_allowlist().get(str(cfg.get("tool_name") or "").strip())
        return bool(tspec and tspec.get("side_effects"))
    return False


async def execute_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets: dict[str, str],
    trigger_payload: dict[str, Any] | None = None,
    store: Any = None,
    depth: int = 0,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
    webhook_response_cb: Any = None,
    simulate: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    """Execute one node with E13 idempotency ledger protection on side-effect nodes."""
    ntype = node["type"]
    cfg = node.get("config") or {}
    idem_tpl = str((node.get("settings") or {}).get("idempotency_key") or cfg.get("idempotency_key") or "").strip()

    if idem_tpl and store is not None and _is_side_effect_node(ntype, cfg) and items:
        def _res_key(it: dict[str, Any], idx: int) -> str:
            return str(
                resolve_value(
                    idem_tpl,
                    it,
                    node_outputs,
                    secrets,
                    items=items,
                    run_index=idx,
                    workflow=workflow,
                    execution_id=execution_id,
                    field_name="idempotency_key",
                )
                or ""
            ).strip()

        if simulate:
            sim_res = await _execute_node_inner(
                node, items, node_outputs, secrets, trigger_payload=trigger_payload, store=store,
                depth=depth, workflow=workflow, execution_id=execution_id, webhook_response_cb=webhook_response_cb, simulate=True,
            )
            for port, plist in sim_res.items():
                for idx, rec in enumerate(plist):
                    if isinstance(rec, dict):
                        src_it = items[idx] if idx < len(items) else items[0]
                        k = _res_key(src_it, idx)
                        if k:
                            prev = store.check_idempotency(k)
                            rec["idempotency_key"] = k
                            rec["idempotency_status"] = "already_sent" if prev else "would_send"
            return sim_res

        # Live execution: skip any item whose idempotency key was already sent!
        skipped_out: list[dict[str, Any]] = []
        fresh_items: list[tuple[int, str, dict[str, Any]]] = []
        for idx, it in enumerate(items):
            k = _res_key(it, idx)
            prev = store.check_idempotency(k) if k else None
            if prev is not None:
                skipped_out.append(
                    {
                        **it,
                        "skipped_duplicate": True,
                        "idempotency_key": k,
                        "idempotency_status": "already_sent",
                        "original_execution_id": prev["execution_id"],
                    }
                )
            else:
                fresh_items.append((idx, k, it))

        if not fresh_items:
            return {"main": skipped_out}

        fresh_res = await _execute_node_inner(
            node, [t[2] for t in fresh_items], node_outputs, secrets, trigger_payload=trigger_payload, store=store,
            depth=depth, workflow=workflow, execution_id=execution_id, webhook_response_cb=webhook_response_cb, simulate=False,
        )
        wf_id = (workflow or {}).get("id", "")
        nid = str(node.get("id") or "")
        for port, plist in fresh_res.items():
            for fidx, rec in enumerate(plist):
                k = fresh_items[fidx][1] if fidx < len(fresh_items) else fresh_items[0][1]
                if k:
                    store.record_idempotency(
                        k, workflow_id=wf_id, node_id=nid, execution_id=execution_id or "adhoc",
                        action=ntype, result=rec if isinstance(rec, dict) else {"value": rec},
                    )
                    if isinstance(rec, dict):
                        rec["idempotency_key"] = k
                        rec["idempotency_status"] = "sent"
        if skipped_out:
            fresh_res["main"] = skipped_out + list(fresh_res.get("main") or [])
        return fresh_res

    return await _execute_node_inner(
        node, items, node_outputs, secrets, trigger_payload=trigger_payload, store=store,
        depth=depth, workflow=workflow, execution_id=execution_id, webhook_response_cb=webhook_response_cb, simulate=simulate,
    )


async def _execute_node_inner(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets: dict[str, str],
    trigger_payload: dict[str, Any] | None = None,
    store: Any = None,
    depth: int = 0,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
    webhook_response_cb: Any = None,
    simulate: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    """Execute one node (built-in or plugin) and return {output_port: [items...]}."""
    ntype = node["type"]
    cfg = node.get("config") or {}

    def _res(val: Any, item: dict[str, Any], idx: int = 0, field_name: str = "") -> Any:
        return resolve_value(
            val,
            item,
            node_outputs,
            secrets,
            items=items,
            run_index=idx,
            workflow=workflow,
            execution_id=execution_id,
            field_name=field_name,
        )

    # P6.1: Simulate Mode — intercept side-effect nodes without sending/writing anything!
    if simulate:
        if ntype == "http_request" and str(cfg.get("method", "GET")).upper() in ("POST", "PUT", "PATCH", "DELETE"):
            method = str(cfg.get("method", "POST")).upper()
            return {
                "main": [
                    {
                        **it,
                        "simulated": True,
                        "would_do": f"HTTP {method}",
                        "url": str(_res(cfg.get("url", ""), it, idx, "url")),
                        "body": _res(cfg.get("body", ""), it, idx, "body"),
                    }
                    for idx, it in enumerate(items)
                ]
            }
        if ntype == "notify_webhook":
            return {
                "main": [
                    {
                        **it,
                        "simulated": True,
                        "would_do": f"Notify ({cfg.get('channel', 'discord')})",
                        "message": str(_res(cfg.get("message", ""), it, idx, "message")),
                    }
                    for idx, it in enumerate(items)
                ]
            }
        if ntype == "smtp_send":
            return {
                "main": [
                    {
                        **it,
                        "simulated": True,
                        "would_do": "Send SMTP Email",
                        "to": str(_res(cfg.get("to_addr", ""), it, idx, "to_addr")),
                        "subject": str(_res(cfg.get("subject", ""), it, idx, "subject")),
                        "body": str(_res(cfg.get("body", ""), it, idx, "body")),
                    }
                    for idx, it in enumerate(items)
                ]
            }
        if ntype == "file_io" and str(cfg.get("operation", "write_json")) in ("write_json", "append_line", "write_binary"):
            return {
                "main": [
                    {
                        "simulated": True,
                        "would_do": f"File {cfg.get('operation', 'write_json')}",
                        "filename": str(_res(cfg.get("filename", "output.json"), items[0] if items else {}, 0, "filename")),
                        "item_count": len(items),
                    }
                ]
            }
        if ntype in ("sql_query", "db_query"):
            q = str(cfg.get("query") or "").strip()
            if not q.lstrip().upper().startswith(("SELECT", "PRAGMA", "WITH")):
                return {"main": [{"simulated": True, "would_do": "SQL write", "query": q, "item_count": len(items)}]}
        if ntype == "run_tool":
            tname = str(cfg.get("tool_name") or "").strip()
            tspec = load_tools_allowlist().get(tname)
            if tspec and tspec.get("side_effects"):
                return {"ok": [{"simulated": True, "would_do": f"Run side-effect tool '{tname}'", "tool": tname}]}

    if ntype == "guardrails":
        return execute_guardrails_node(node, items, node_outputs, secrets, workflow=workflow, execution_id=execution_id)

    if ntype == "mcp_client":
        server_url = str(cfg.get("server_url") or "http://127.0.0.1:8600/mcp").strip()
        op = str(cfg.get("operation") or "list_tools")
        out = []
        async with httpx.AsyncClient(timeout=20.0) as client:
            for idx, it in enumerate(items):
                if op == "list_tools":
                    rpc = {"jsonrpc": "2.0", "id": idx + 1, "method": "tools/list", "params": {}}
                else:
                    tname = str(_res(cfg.get("tool_name", ""), it, idx, "tool_name")).strip()
                    args_obj = _res(_parse_json_or(cfg.get("arguments", "{}"), {}), it, idx, "arguments")
                    rpc = {"jsonrpc": "2.0", "id": idx + 1, "method": "tools/call", "params": {"name": tname, "arguments": args_obj}}
                resp = await client.post(server_url, json=rpc)
                resp.raise_for_status()
                body = resp.json()
                if "error" in body:
                    raise RuntimeError(f"MCP error: {body['error']}")
                out.append({**it, "mcp_result": body.get("result")})
        return {"main": out}

    if ntype in _PLUGIN_HANDLERS:
        ctx = {
            "node_outputs": node_outputs,
            "secrets": secrets,
            "store": store,
            "depth": depth,
            "workflow": workflow,
            "execution_id": execution_id,
        }
        return await _PLUGIN_HANDLERS[ntype](node, items, ctx)

    if ntype in FINANCE_NODE_TYPES:
        return execute_finance_node(
            node, items, node_outputs, secrets, store=store, workflow=workflow, execution_id=execution_id
        )

    if ntype in V2_NODE_TYPES:
        return await execute_v2_node(
            node,
            items,
            node_outputs,
            secrets,
            trigger_payload=trigger_payload,
            store=store,
            workflow=workflow,
            execution_id=execution_id,
        )

    if ntype in DOC_SQL_NODE_TYPES:
        return execute_doc_sql_node(
            node,
            items,
            node_outputs,
            secrets,
            workflow=workflow,
            execution_id=execution_id,
        )

    if ntype in PLATFORM_NODE_TYPES:
        return await execute_platform_node(
            node,
            items,
            node_outputs,
            secrets,
            store=store,
            workflow=workflow,
            execution_id=execution_id,
            simulate=simulate,
        )

    if ntype in TRANSFORM_TYPES:
        return execute_transform_node(
            node, items, node_outputs, secrets, workflow=workflow, execution_id=execution_id
        )

    if ntype in EMAIL_TRIGGER_TYPES:
        return await execute_email_trigger_node(
            node, node_outputs, secrets, store=store, workflow=workflow, execution_id=execution_id
        )

    if ntype in RAG_TYPES:
        return await execute_rag_node(
            node, items, node_outputs, secrets, store=store, workflow=workflow, execution_id=execution_id
        )

    if ntype in INTEGRATION_TYPES:
        return await execute_integration_node(
            node, items, node_outputs, secrets, store=store, workflow=workflow, execution_id=execution_id, simulate=simulate
        )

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
                    "cron": str(cfg.get("cron") or ""),
                    "interval_seconds": float(cfg.get("interval_seconds", 60)),
                }
            ]
        }

    if ntype == "set_fields":
        keep = bool(cfg.get("keep_existing", True))
        raw_fields = _parse_json_or(cfg.get("fields", "{}"), {})
        out = []
        for idx, item in enumerate(items):
            resolved = _res(raw_fields, item, idx, "fields")
            out.append({**item, **resolved} if keep else dict(resolved))
        return {"main": out}

    if ntype == "if_branch":
        op = str(cfg.get("operator", "gt"))
        trues, falses = [], []
        for idx, item in enumerate(items):
            left = _res(cfg.get("left", ""), item, idx, "left")
            right = _res(cfg.get("right", ""), item, idx, "right")
            (trues if _eval_condition(left, op, right) else falses).append(item)
        return {"true": trues, "false": falses}

    if ntype == "switch":
        c0 = str(cfg.get("case_0", "")).strip()
        c1 = str(cfg.get("case_1", "")).strip()
        r0, r1, fb = [], [], []
        for idx, item in enumerate(items):
            val = str(_res(cfg.get("value", ""), item, idx, "value")).strip()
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
        for idx, item in enumerate(items):
            left = _res(cfg.get("left", ""), item, idx, "left")
            right = _res(cfg.get("right", ""), item, idx, "right")
            if _eval_condition(left, op, right):
                kept.append(item)
        return {"main": kept}

    if ntype == "delay":
        secs = min(max(float(cfg.get("seconds", 1)), 0.0), 30.0)
        await asyncio.sleep(secs)
        return {"main": items}

    if ntype == "wait_resume":
        mode = str(cfg.get("mode") or "callback")
        token = py_secrets.token_urlsafe(16)
        first_item = items[0] if items else {}
        title = str(_res(cfg.get("title", "Waiting for Resume"), first_item, 0, "title"))
        summary = str(_res(cfg.get("summary", ""), first_item, 0, "summary"))
        form_fields = str(cfg.get("form_fields") or "comment")
        resume_at: str | None = None
        if mode == "duration":
            secs = max(0.1, float(cfg.get("seconds") or 60))
            dt = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=secs)
            resume_at = dt.isoformat(timespec="seconds")
        elif mode == "until_date":
            raw_iso = str(_res(cfg.get("until_iso", ""), first_item, 0, "until_iso")).strip()
            if not raw_iso:
                raise ValueError("Wait (until_date) requires an ISO timestamp")
            if raw_iso.endswith("Z"):
                raw_iso = raw_iso[:-1] + "+00:00"
            dt = datetime.datetime.fromisoformat(raw_iso)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            resume_at = dt.isoformat(timespec="seconds")
        raise PauseExecution(
            {
                "token": token,
                "node_type": "wait_resume",
                "mode": mode,
                "title": title,
                "summary": summary,
                "form_fields": form_fields,
                "resume_at": resume_at,
                "items": items,
                "resume_url": f"/resume/{execution_id}/{token}",
            }
        )

    if ntype == "human_approval":
        token = py_secrets.token_urlsafe(16)
        first_item = items[0] if items else {}
        title = str(_res(cfg.get("title", "Approval Required"), first_item, 0, "title"))
        summary = str(_res(cfg.get("summary", ""), first_item, 0, "summary"))
        hint = str(_res(cfg.get("approver_hint", ""), first_item, 0, "approver_hint"))
        req_approvers = max(1, min(int(cfg.get("required_approvers") or 1), 10))
        started_by = str(_res(cfg.get("started_by", ""), first_item, 0, "started_by")).strip()
        if not started_by and isinstance(first_item, dict):
            started_by = str(first_item.get("started_by") or "").strip()
        editable_fields = str(cfg.get("editable_fields") or "").strip()
        now_dt = datetime.datetime.now(datetime.timezone.utc)
        sla_mins = float(cfg.get("sla_minutes") or 0)
        esc_mins = float(cfg.get("escalation_minutes") or 0)
        sla_due_at = (now_dt + datetime.timedelta(minutes=sla_mins)).isoformat(timespec="seconds") if sla_mins > 0 else None
        escalate_at = (now_dt + datetime.timedelta(minutes=esc_mins)).isoformat(timespec="seconds") if esc_mins > 0 else None
        escalate_action = str(cfg.get("escalation_action") or "none").strip()
        raise PauseExecution(
            {
                "token": token,
                "node_type": "human_approval",
                "mode": "approval",
                "title": title,
                "summary": f"{summary} ({hint})" if hint else summary,
                "form_fields": "approver,comment",
                "resume_at": None,
                "items": items,
                "required_approvers": req_approvers,
                "started_by": started_by,
                "editable_fields": editable_fields,
                "sla_due_at": sla_due_at,
                "escalate_at": escalate_at,
                "escalate_action": escalate_action,
                "approve_url": f"/approve/{execution_id}/{token}",
                "resume_url": f"/resume/{execution_id}/{token}",
            }
        )

    if ntype == "respond_webhook":
        status_code = max(100, min(int(cfg.get("status_code") or 200), 599))
        first_item = items[0] if items else {}
        headers = _res(_parse_json_or(cfg.get("headers", "{}"), {}), first_item, 0, "headers")
        raw_body = cfg.get("body", '{"ok": true}')
        if isinstance(raw_body, str) and raw_body.strip():
            try:
                body_parsed = json.loads(raw_body)
                body = _res(body_parsed, first_item, 0, "body")
            except ValueError:
                resolved_body = _res(raw_body, first_item, 0, "body")
                if isinstance(resolved_body, str):
                    try:
                        body = json.loads(resolved_body)
                    except ValueError:
                        body = resolved_body
                else:
                    body = resolved_body
        else:
            body = _res(raw_body, first_item, 0, "body") if raw_body is not None else {"ok": True}
        resp_spec = {
            "status_code": status_code,
            "headers": {str(k): str(v) for k, v in (headers.items() if isinstance(headers, dict) else [])},
            "body": body,
        }
        if callable(webhook_response_cb):
            webhook_response_cb(resp_spec)
        return {"main": [{"webhook_responded": True, **resp_spec}]}

    if ntype == "http_request":
        method = str(cfg.get("method", "GET")).upper()
        timeout = min(max(float(cfg.get("timeout", 15)), 1.0), 60.0)
        cred_ref = str(cfg.get("credential") or "").strip()
        resp_fmt = str(cfg.get("response_format") or "auto")
        upload_prop = str(cfg.get("upload_binary_property") or "").strip()
        out = []
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            for idx, item in enumerate(items):
                url = str(_res(cfg.get("url", ""), item, idx, "url")).strip()
                if not url:
                    raise ValueError("HTTP Request node requires a URL")
                headers = _res(_parse_json_or(cfg.get("headers", "{}"), {}), item, idx, "headers")
                headers = await _apply_credential_headers(cred_ref, headers, store)
                req_kwargs: dict[str, Any] = {"headers": headers}
                if upload_prop:
                    bmeta = (item.get("binary") or {}).get(upload_prop)
                    if not bmeta or not bmeta.get("ref"):
                        raise ValueError(f"Binary property '{upload_prop}' not found on item for upload")
                    bpath = resolve_binary_ref(bmeta["ref"])
                    req_kwargs["files"] = {
                        "file": (bmeta.get("file_name", bpath.name), bpath.read_bytes(), bmeta.get("mime_type", "application/octet-stream"))
                    }
                else:
                    raw_body = cfg.get("body", "")
                    if isinstance(raw_body, str) and raw_body.strip():
                        req_kwargs["json"] = _res(_parse_json_or(raw_body, {}), item, idx, "body")
                    elif isinstance(raw_body, (dict, list)):
                        req_kwargs["json"] = _res(raw_body, item, idx, "body")
                resp = await client.request(method, url, **req_kwargs)
                if resp.status_code >= 400:
                    raise httpx.HTTPStatusError(f"HTTP {resp.status_code} from {url}", request=resp.request, response=resp)
                if resp_fmt == "binary":
                    fname = Path(urlparse(str(resp.url)).path).name or "download.bin"
                    ctype = (resp.headers.get("content-type") or "application/octet-stream").split(";")[0].strip()
                    bmeta = save_binary(execution_id or "adhoc", resp.content, fname, ctype)
                    out.append({"status_code": resp.status_code, "ok": True, "url": str(resp.url), "binary": {"data": bmeta}})
                else:
                    try:
                        data = resp.json()
                    except ValueError:
                        data = resp.text[:4000]
                    out.append({"status_code": resp.status_code, "ok": True, "url": str(resp.url), "data": data})
        return {"main": out}

    if ntype == "code_python":
        code = str(cfg.get("code", "result = items"))
        timeout_s = min(max(float(cfg.get("timeout_s") or 30), 0.2), 120.0)
        res = await _run_python_subprocess(code, items, timeout_s=timeout_s)
        if isinstance(res, dict):
            return {"main": [res]}
        if isinstance(res, list):
            return {"main": [x if isinstance(x, dict) else {"value": x} for x in res]}
        return {"main": [{"value": res}]}

    if ntype == "file_io":
        op = str(cfg.get("operation", "write_json"))
        fname = str(_res(cfg.get("filename", "output.json"), items[0] if items else {}, 0, "filename"))
        path = _safe_workspace_path(fname)
        bprop = str(cfg.get("binary_property") or "data").strip()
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
            lines = [str(_res(cfg.get("content", "{{ $json }}"), it, idx, "content")) for idx, it in enumerate(items)]
            with path.open("a", encoding="utf-8") as f:
                for line in lines:
                    f.write(line + "\n")
            return {"main": [{"appended": str(path), "lines": len(lines)}]}
        if op == "read_binary":
            if not path.exists():
                raise FileNotFoundError(f"Workspace file not found: {path.name}")
            bmeta = save_binary(execution_id or "adhoc", path.read_bytes(), path.name)
            return {"main": [{"file_name": bmeta["file_name"], "binary": {bprop: bmeta}}]}
        if op == "write_binary":
            first = items[0] if items else {}
            bmeta = (first.get("binary") or {}).get(bprop)
            if not bmeta or not bmeta.get("ref"):
                raise ValueError(f"Binary property '{bprop}' not found on item")
            src = resolve_binary_ref(bmeta["ref"])
            raw = src.read_bytes()
            path.write_bytes(raw)
            return {"main": [{"written": str(path), "bytes": len(raw), "binary": {bprop: bmeta}}]}
        raise ValueError(f"Unknown file_io operation: {op}")

    if ntype == "ai_llm":
        provider = str(cfg.get("provider", "ollama"))
        model = str(cfg.get("model", "llama3.2")).strip()
        base_url = str(cfg.get("base_url", ""))
        json_mode = bool(cfg.get("json_mode", False))
        out = []
        for idx, item in enumerate(items):
            api_key = str(_res(cfg.get("api_key", ""), item, idx, "api_key")).strip()
            sys_prompt = str(_res(cfg.get("system_prompt", ""), item, idx, "system_prompt"))
            user_prompt = str(_res(cfg.get("prompt", ""), item, idx, "prompt"))
            res_llm = await call_llm_with_fallbacks(
                provider=provider,
                model=model,
                user_prompt=user_prompt,
                system_prompt=sys_prompt,
                api_key=api_key,
                base_url=base_url,
                fallback_models=cfg.get("fallback_models"),
            )
            text = res_llm["text"]
            rec = {
                **item,
                "llm_response": text,
                "llm_model": res_llm["model"],
                "llm_provider": res_llm["provider"],
                "model_used": res_llm.get("model_used"),
                "fallback_used": bool(res_llm.get("fallback_used", False)),
                "attempted_models": res_llm.get("attempted_models") or [],
                "llm_usage": res_llm["usage"],
            }
            if json_mode:
                cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", text.strip(), flags=re.I)
                rec["llm_json"] = json.loads(cleaned)
            out.append(rec)
        return {"main": out}

    if ntype == "ai_agent":
        return await execute_ai_agent_node(
            node,
            items,
            node_outputs,
            secrets,
            safe_eval_arithmetic=safe_eval_arithmetic,
            pause_exc_cls=PauseExecution,
            store=store,
            depth=depth,
            workflow=workflow,
            execution_id=execution_id,
            simulate=simulate,
        )

    if ntype == "structured_extract":
        provider = str(cfg.get("provider", "ollama"))
        model = str(cfg.get("model", "llama3.2")).strip()
        base_url = str(cfg.get("base_url", ""))
        schema_fields = _parse_json_or(cfg.get("schema_fields", "[]"), [])
        rules_raw = str(cfg.get("arithmetic_rules") or "")
        rules = [line.strip() for line in re.split(r"[\n;]+", rules_raw) if line.strip()]
        retry_invalid = bool(cfg.get("retry_on_invalid", True))
        auto_items: list[dict[str, Any]] = []
        review_items: list[dict[str, Any]] = []

        for idx, item in enumerate(items):
            # Resolve source text from expression OR attached binary PDF/DOCX/TXT
            src_text = str(_res(cfg.get("text_source", "{{ $json.text }}"), item, idx, "text_source") or "").strip()
            if (not src_text or src_text == "None") and isinstance(item.get("binary"), dict) and item["binary"].get("data"):
                bmeta = item["binary"]["data"]
                bpath = resolve_binary_ref(bmeta["ref"])
                ext = Path(bmeta.get("file_name") or bpath.name).suffix.lower()
                if ext == ".pdf":
                    import pdfplumber

                    with pdfplumber.open(bpath) as pdf:
                        src_text = "\n\n".join((p.extract_text() or "").strip() for p in pdf.pages)
                elif ext == ".docx":
                    import docx

                    src_text = "\n".join(p.text for p in docx.Document(str(bpath)).paragraphs if p.text.strip())
                else:
                    src_text = bpath.read_text(encoding="utf-8", errors="replace")

            pre_raw = cfg.get("pre_extracted_json", "")
            tot_usage = {"provider": provider, "model": model, "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "cost_usd": 0.0, "latency_ms": 0.0}
            attempts_used = 0
            verified: dict[str, Any] | None = None

            if isinstance(pre_raw, str) and pre_raw.strip():
                pre_resolved = _res(_parse_json_or(pre_raw, {}), item, idx, "pre_extracted_json")
                verified = verify_extraction(
                    src_text,
                    pre_resolved.get("fields") or pre_resolved,
                    pre_resolved.get("quotes") or {},
                    schema_fields,
                    rules,
                )
            elif isinstance(pre_raw, dict) and pre_raw:
                verified = verify_extraction(
                    src_text,
                    pre_raw.get("fields") or pre_raw,
                    pre_raw.get("quotes") or {},
                    schema_fields,
                    rules,
                )
            else:
                api_key = str(_res(cfg.get("api_key", ""), item, idx, "api_key")).strip()
                sys_prompt = (
                    "You are a strict document extraction engine. Return ONLY valid JSON with two keys: "
                    '{"fields": {<field_name>: <value>}, "quotes": {<field_name>: "<exact verbatim quote from source text>"}}. '
                    "Every extracted field MUST have an exact verbatim quote copied from the source text."
                )
                base_prompt = (
                    f"Schema fields: {json.dumps(schema_fields)}\n"
                    f"Arithmetic rules: {json.dumps(rules)}\n\n"
                    f"Source document:\n{src_text}"
                )
                feedback = ""
                max_tries = 2 if retry_invalid else 1
                for attempt in range(max_tries):
                    attempts_used = attempt + 1
                    prompt = base_prompt if not feedback else f"{base_prompt}\n\nPrevious extraction failed validation:\n{feedback}\nFix these exact issues and return ONLY valid JSON."
                    r_llm = await call_llm_unified(
                        provider=provider,
                        model=model,
                        user_prompt=prompt,
                        system_prompt=sys_prompt,
                        api_key=api_key,
                        base_url=base_url,
                    )
                    u = r_llm["usage"]
                    tot_usage["prompt_tokens"] += u["prompt_tokens"]
                    tot_usage["completion_tokens"] += u["completion_tokens"]
                    tot_usage["total_tokens"] += u["total_tokens"]
                    tot_usage["cost_usd"] = round(tot_usage["cost_usd"] + u["cost_usd"], 6)
                    tot_usage["latency_ms"] = round(tot_usage["latency_ms"] + u["latency_ms"], 1)
                    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", r_llm["text"].strip(), flags=re.I)
                    try:
                        parsed = json.loads(cleaned)
                        extracted_fields = parsed.get("fields") if isinstance(parsed.get("fields"), dict) else parsed
                        extracted_quotes = parsed.get("quotes") if isinstance(parsed.get("quotes"), dict) else {}
                        verified = verify_extraction(src_text, extracted_fields, extracted_quotes, schema_fields, rules)
                    except ValueError as exc:
                        verified = {
                            "passed": False,
                            "port": "review",
                            "reasons": [f"Model returned invalid JSON: {exc}"],
                            "fields": {},
                            "quotes": {},
                        }
                    if verified["passed"]:
                        break
                    feedback = "; ".join(verified["reasons"])

            assert verified is not None
            out_rec = {
                **item,
                **verified["fields"],
                "extracted_fields": verified["fields"],
                "quotes": verified["quotes"],
                "checks_passed": verified["passed"],
                "check_reasons": verified["reasons"],
                "extraction_attempts": attempts_used,
                "llm_usage": tot_usage,
            }
            if verified["port"] == "auto":
                auto_items.append(out_rec)
            else:
                review_items.append(out_rec)
        return {"auto": auto_items, "review": review_items}

    if ntype == "sub_workflow":
        if depth >= 5:
            raise ValueError("Maximum sub-workflow recursion depth (5) exceeded")
        if store is None:
            raise ValueError("Sub-Workflow node requires an active workflow store")
        target_id = str(cfg.get("workflow_id") or "").strip()
        target_wf = store.get_workflow(target_id)
        if not target_wf:
            raise ValueError(f"Sub-workflow not found: {target_id}")
        from flowforge.engine import run_workflow as _run_sub

        out = []
        for item in items:
            sub_rec = await _run_sub(target_wf, secrets, trigger_type="sub_workflow", trigger_payload=item, store=store, depth=depth + 1)
            if sub_rec["status"] != "success":
                raise RuntimeError(f"Sub-workflow '{target_id}' failed: {sub_rec.get('error')}")
            # Collect leaf outputs from sub-workflow
            leaves = [r for r in sub_rec["node_results"].values() if r["status"] == "success"]
            last_out = leaves[-1]["outputs"] if leaves else {}
            flat = [it for plist in last_out.values() for it in plist]
            out.extend(flat or [{"sub_workflow": target_id, "status": "success"}])
        return {"main": out}

    if ntype == "parallel_map":
        return await execute_parallel_map_node(node, items, secrets, store=store, depth=depth, simulate=simulate)

    if ntype == "loop_paginate":
        mode = str(cfg.get("mode", "chunk_batches"))
        max_pages = max(1, min(int(cfg.get("max_pages") or 50), 1000))
        if mode == "chunk_batches":
            batch_node = {**node, "config": {**cfg, "max_batches": max_pages}}
            return await execute_concurrent_batch_loop(batch_node, items, secrets, store=store, depth=depth, simulate=simulate)
        url_tpl = str(cfg.get("url_template") or "").strip()
        if not url_tpl:
            raise ValueError("Loop / Paginate (http_pages) requires url_template with {page}")
        out = []
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            for page in range(1, max_pages + 1):
                url = url_tpl.replace("{page}", str(page))
                resp = await client.get(url)
                resp.raise_for_status()
                data = resp.json()
                if isinstance(data, list):
                    if not data:
                        break
                    for elem in data:
                        out.append({**(elem if isinstance(elem, dict) else {"value": elem}), "_page": page})
                else:
                    out.append({"_page": page, "data": data})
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
            exec_items = items[:1] if (is_select and not raw_params) else items
            for item in exec_items:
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
                body = {"content": msg} if channel == "discord" else ({"text": msg} if channel == "slack" else {"message": msg, "item": item})
                resp = await client.post(url, json=body)
                resp.raise_for_status()
                out.append({**item, "notified": True, "channel": channel, "status_code": resp.status_code})
        return {"main": out}

    if ntype == "run_tool":
        tool_name = str(_res(cfg.get("tool_name", ""), items[0] if items else {}, 0, "tool_name")).strip()
        if not tool_name:
            raise ValueError("Run Tool requires an allowlisted tool_name from tools.toml")
        timeout_ovr = cfg.get("timeout_s")
        port, res_item = await execute_allowlisted_tool(
            tool_name,
            items,
            timeout_override=float(timeout_ovr) if timeout_ovr else None,
            execution_id=execution_id,
        )
        return {port: [res_item]}

    if ntype == "extract_file":
        bprop = str(cfg.get("binary_property") or "data").strip()
        fmt = str(cfg.get("format") or "auto").lower()
        out = []
        for item in items:
            bmeta = (item.get("binary") or {}).get(bprop)
            if not bmeta or not bmeta.get("ref"):
                raise ValueError(f"Binary property '{bprop}' not found on item")
            path = resolve_binary_ref(bmeta["ref"])
            fname = bmeta.get("file_name") or path.name
            eff_fmt = fmt
            if eff_fmt == "auto":
                ext = Path(fname).suffix.lower().lstrip(".")
                eff_fmt = ext if ext in ("pdf", "xlsx", "docx", "csv", "json") else "text"

            if eff_fmt == "csv":
                text = path.read_text(encoding="utf-8-sig", errors="replace")
                for row in csv.DictReader(io.StringIO(text)):
                    out.append(dict(row))
            elif eff_fmt == "json":
                data = json.loads(path.read_text(encoding="utf-8"))
                rows = data if isinstance(data, list) else [data]
                out.extend(r if isinstance(r, dict) else {"value": r} for r in rows)
            elif eff_fmt == "xlsx":
                import openpyxl

                wb = openpyxl.load_workbook(path, data_only=True)
                try:
                    ws = wb.active
                    rows_iter = list(ws.iter_rows(values_only=True))
                finally:
                    wb.close()
                if rows_iter:
                    headers = [str(h if h is not None else f"col_{i}") for i, h in enumerate(rows_iter[0])]
                    for r in rows_iter[1:]:
                        if any(v is not None for v in r):
                            out.append({headers[i]: (r[i] if i < len(r) else None) for i in range(len(headers))})
            elif eff_fmt == "pdf":
                import pdfplumber

                pages: list[str] = []
                with pdfplumber.open(path) as pdf:
                    for page in pdf.pages:
                        pages.append((page.extract_text() or "").strip())
                out.append({
                    "file_name": fname,
                    "page_count": len(pages),
                    "pages": pages,
                    "text": "\n\n".join(p for p in pages if p),
                    "binary": item.get("binary"),
                })
            elif eff_fmt == "docx":
                import docx

                doc = docx.Document(str(path))
                paras = [p.text for p in doc.paragraphs if p.text.strip()]
                tables = [[[cell.text.strip() for cell in row.cells] for row in t.rows] for t in doc.tables]
                out.append({
                    "file_name": fname,
                    "paragraphs": paras,
                    "tables": tables,
                    "text": "\n".join(paras),
                    "binary": item.get("binary"),
                })
            else:
                out.append({"file_name": fname, "text": path.read_text(encoding="utf-8", errors="replace"), "binary": item.get("binary")})
        return {"main": out}

    if ntype == "convert_to_file":
        fmt = str(cfg.get("format") or "csv").lower()
        first = items[0] if items else {}
        fname = str(_res(cfg.get("file_name", f"export.{fmt}"), first, 0, "file_name")).strip() or f"export.{fmt}"
        bprop = str(cfg.get("binary_property") or "data").strip()
        clean_rows = [{k: v for k, v in it.items() if k != "binary"} for it in items]

        if fmt == "csv":
            keys = list(dict.fromkeys(k for r in clean_rows for k in r.keys()))
            buf = io.StringIO()
            if keys:
                writer = csv.DictWriter(buf, fieldnames=keys)
                writer.writeheader()
                for r in clean_rows:
                    writer.writerow({k: (json.dumps(r.get(k)) if isinstance(r.get(k), (dict, list)) else r.get(k, "")) for k in keys})
            raw_bytes = buf.getvalue().encode("utf-8")
            mime = "text/csv"
        elif fmt == "json":
            raw_bytes = json.dumps(clean_rows, indent=2, default=str).encode("utf-8")
            mime = "application/json"
        elif fmt == "xlsx":
            import openpyxl

            wb = openpyxl.Workbook()
            ws = wb.active
            keys = list(dict.fromkeys(k for r in clean_rows for k in r.keys()))
            if keys:
                ws.append(keys)
                for r in clean_rows:
                    ws.append([json.dumps(r.get(k)) if isinstance(r.get(k), (dict, list)) else r.get(k) for k in keys])
            bio = io.BytesIO()
            wb.save(bio)
            raw_bytes = bio.getvalue()
            mime = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        else:
            tfield = str(cfg.get("text_field") or "text")
            lines = [str(r.get(tfield, json.dumps(r))) for r in clean_rows]
            raw_bytes = "\n".join(lines).encode("utf-8")
            mime = "text/plain"

        bmeta = save_binary(execution_id or "adhoc", raw_bytes, fname, mime)
        return {"main": [{"file_name": bmeta["file_name"], "rows": len(clean_rows), "size": bmeta["size"], "binary": {bprop: bmeta}}]}

    if ntype == "compress_zip":
        op = str(cfg.get("operation") or "zip").lower()
        bprop = str(cfg.get("binary_property") or "data").strip()
        if op == "zip":
            first = items[0] if items else {}
            zname = str(_res(cfg.get("file_name", "bundle.zip"), first, 0, "file_name")).strip() or "bundle.zip"
            bio = io.BytesIO()
            added: list[str] = []
            with zipfile.ZipFile(bio, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                for it in items:
                    bmeta = (it.get("binary") or {}).get(bprop)
                    if bmeta and bmeta.get("ref"):
                        src = resolve_binary_ref(bmeta["ref"])
                        arcname = bmeta.get("file_name") or src.name
                        zf.write(src, arcname=arcname)
                        added.append(arcname)
            bmeta_out = save_binary(execution_id or "adhoc", bio.getvalue(), zname, "application/zip")
            return {"main": [{"file_name": bmeta_out["file_name"], "files": added, "count": len(added), "binary": {bprop: bmeta_out}}]}

        if op == "unzip":
            out = []
            for it in items:
                bmeta = (it.get("binary") or {}).get(bprop)
                if not bmeta or not bmeta.get("ref"):
                    raise ValueError(f"Binary property '{bprop}' not found for unzip")
                src = resolve_binary_ref(bmeta["ref"])
                with zipfile.ZipFile(src, "r") as zf:
                    for info in zf.infolist():
                        if info.is_dir():
                            continue
                        extracted = save_binary(execution_id or "adhoc", zf.read(info), Path(info.filename).name)
                        out.append({"file_name": extracted["file_name"], "size": extracted["size"], "binary": {bprop: extracted}})
            return {"main": out}
        raise ValueError(f"Unknown compress_zip operation: {op}")

    raise ValueError(f"Unknown node type: {ntype}")
