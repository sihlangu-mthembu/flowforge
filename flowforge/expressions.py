"""Expression resolver supporting n8n-style {{ $json.field }} templates.

Supported roots:
  - $json.<path>                   Current item payload
  - $node["Node Name"].json.<path> First output item of an upstream node
  - $secret.<KEY>                  Local secrets vault (falls back to env)
  - $env.<KEY>                     Environment variable
  - $now                           Current UTC ISO-8601 timestamp
"""

from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from typing import Any

EXPR_RE = re.compile(r"\{\{\s*(.*?)\s*\}\}")
NODE_REF_RE = re.compile(r'^\$node\[(?:"([^"]+)"|\'([^\']+)\')\]\.json(?:\.(.*))?$')
INDEX_RE = re.compile(r"^([^\[\]]+)(?:\[(\d+)\])?$")


def _walk(obj: Any, path: str) -> Any:
    if not path:
        return obj
    cur = obj
    for part in path.split("."):
        if cur is None:
            return None
        m = INDEX_RE.match(part)
        if not m:
            return None
        key, idx = m.group(1), m.group(2)
        if isinstance(cur, dict):
            cur = cur.get(key)
        elif isinstance(cur, list) and key.isdigit():
            i = int(key)
            cur = cur[i] if 0 <= i < len(cur) else None
        else:
            return None
        if idx is not None:
            i = int(idx)
            if isinstance(cur, list) and 0 <= i < len(cur):
                cur = cur[i]
            else:
                return None
    return cur


def eval_expr(expr: str, item: dict[str, Any], node_outputs: dict[str, list[dict]], secrets: dict[str, str]) -> Any:
    expr = expr.strip()
    if expr == "$now":
        return datetime.now(timezone.utc).isoformat(timespec="seconds")
    if expr == "$json":
        return item
    if expr.startswith("$json."):
        return _walk(item, expr[6:])
    if expr.startswith("$secret."):
        key = expr[8:].strip()
        return secrets.get(key, os.getenv(key, ""))
    if expr.startswith("$env."):
        return os.getenv(expr[5:].strip(), "")
    m = NODE_REF_RE.match(expr)
    if m:
        node_name = m.group(1) or m.group(2)
        rest = m.group(3) or ""
        items = node_outputs.get(node_name) or []
        first = items[0] if items else {}
        return _walk(first, rest) if rest else first
    return expr


def resolve_value(
    value: Any,
    item: dict[str, Any],
    node_outputs: dict[str, list[dict]],
    secrets: dict[str, str],
) -> Any:
    """Recursively resolve {{ ... }} expressions in strings, lists, and dicts."""
    if isinstance(value, str):
        matches = list(EXPR_RE.finditer(value))
        if not matches:
            return value
        # If the entire string is a single {{ expr }}, preserve its native type
        if len(matches) == 1 and matches[0].span() == (0, len(value)):
            val = eval_expr(matches[0].group(1), item, node_outputs, secrets)
            return val
        def _repl(m: re.Match) -> str:
            val = eval_expr(m.group(1), item, node_outputs, secrets)
            return "" if val is None else str(val)
        return EXPR_RE.sub(_repl, value)
    if isinstance(value, list):
        return [resolve_value(v, item, node_outputs, secrets) for v in value]
    if isinstance(value, dict):
        return {k: resolve_value(v, item, node_outputs, secrets) for k, v in value.items()}
    return value
