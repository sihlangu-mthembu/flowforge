"""Safe, expressive {{ ... }} template & expression engine powered by simpleeval + jmespath.

Supports:
  - Arithmetic & logic: {{ $json.amount * 1.15 }}, {{ $json.a + $json.b }}
  - Conditionals (JS ternary & Python): {{ $json.total > 1000 ? 'big' : 'small' }},
    {{ 'big' if $json.total > 1000 else 'small' }}
  - Full item & node access:
      $json, $input.all(), $input.first(), $input.item,
      $node["X"].all(), $node["X"].first(), $node["X"].item, $node["X"].json
  - Context vars: $now, $today, $workflow.id/.name, $execution.id, $runIndex, $secret, $env
  - Helpers: $date(...).plus(days=3).format('YYYY-MM-DD'), $jmespath(obj, 'path'),
    len, upper, lower, strip, title, replace, split, join, round, abs, min, max, sum,
    sorted, unique, get(obj, path, default), coalesce, first, last, flatten, keys, values
"""

from __future__ import annotations

import ast
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any

import jmespath
from simpleeval import EvalWithCompoundTypes, InvalidExpression

EXPR_RE = re.compile(r"\{\{\s*(.*?)\s*\}\}", re.DOTALL)
MAX_EXPR_LEN = 2000
MAX_AST_NODES = 250


class ExpressionError(ValueError):
    """Error raised when an expression fails to parse or evaluate, naming field & expression."""

    def __init__(self, message: str, expression: str = "", field: str = "") -> None:
        self.expression = expression
        self.field = field
        prefix = f"Expression error in field '{field}'" if field else "Expression error"
        super().__init__(f"{prefix} (`{expression}`): {message}")


class _DateHelper:
    """Immutable UTC datetime helper for $date(...).plus(...).format(...)."""

    def __init__(self, dt: datetime | None = None) -> None:
        if dt is None:
            self._dt = datetime.now(timezone.utc)
        elif isinstance(dt, _DateHelper):
            self._dt = dt._dt
        elif isinstance(dt, datetime):
            self._dt = dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        elif isinstance(dt, (int, float)):
            self._dt = datetime.fromtimestamp(float(dt), tz=timezone.utc)
        elif isinstance(dt, str):
            raw = dt.strip()
            if not raw:
                self._dt = datetime.now(timezone.utc)
            else:
                if raw.endswith("Z"):
                    raw = raw[:-1] + "+00:00"
                parsed = datetime.fromisoformat(raw)
                self._dt = parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        else:
            raise ValueError(f"Unsupported date value: {dt!r}")

    @property
    def year(self) -> int:
        return self._dt.year

    @property
    def month(self) -> int:
        return self._dt.month

    @property
    def day(self) -> int:
        return self._dt.day

    def plus(
        self,
        *,
        days: float = 0,
        hours: float = 0,
        minutes: float = 0,
        seconds: float = 0,
        weeks: float = 0,
    ) -> _DateHelper:
        return _DateHelper(
            self._dt + timedelta(days=days, hours=hours, minutes=minutes, seconds=seconds, weeks=weeks)
        )

    def minus(
        self,
        *,
        days: float = 0,
        hours: float = 0,
        minutes: float = 0,
        seconds: float = 0,
        weeks: float = 0,
    ) -> _DateHelper:
        return _DateHelper(
            self._dt - timedelta(days=days, hours=hours, minutes=minutes, seconds=seconds, weeks=weeks)
        )

    def format(self, fmt: str = "YYYY-MM-DD") -> str:
        if "%" in fmt:
            return self._dt.strftime(fmt)
        out = fmt
        for token, directive in (
            ("YYYY", "%Y"),
            ("MM", "%m"),
            ("DD", "%d"),
            ("HH", "%H"),
            ("mm", "%M"),
            ("ss", "%S"),
        ):
            out = out.replace(token, directive)
        return self._dt.strftime(out)

    def iso(self) -> str:
        return self._dt.isoformat(timespec="seconds")

    def timestamp(self) -> float:
        return self._dt.timestamp()

    def __str__(self) -> str:
        return self.iso()

    def __repr__(self) -> str:
        return self.iso()


class _InputProxy:
    def __init__(self, all_items: list[dict[str, Any]], current_item: dict[str, Any]) -> None:
        self._all = all_items
        self._item = current_item

    def all(self) -> list[dict[str, Any]]:
        return list(self._all)

    def first(self) -> dict[str, Any]:
        return self._all[0] if self._all else {}

    def last(self) -> dict[str, Any]:
        return self._all[-1] if self._all else {}

    @property
    def item(self) -> dict[str, Any]:
        return self._item

    @property
    def json(self) -> dict[str, Any]:
        return self._item


class _NodeEntryProxy:
    def __init__(self, items: list[dict[str, Any]], run_index: int = 0) -> None:
        self._items = items
        self._run_index = run_index

    def all(self) -> list[dict[str, Any]]:
        return list(self._items)

    def first(self) -> dict[str, Any]:
        return self._items[0] if self._items else {}

    def last(self) -> dict[str, Any]:
        return self._items[-1] if self._items else {}

    @property
    def item(self) -> dict[str, Any]:
        if 0 <= self._run_index < len(self._items):
            return self._items[self._run_index]
        return self._items[0] if self._items else {}

    @property
    def json(self) -> dict[str, Any]:
        return self._items[0] if self._items else {}


class _NodesMapProxy:
    def __init__(self, node_outputs: dict[str, list[dict[str, Any]]], run_index: int = 0) -> None:
        self._outputs = node_outputs
        self._run_index = run_index

    def __getitem__(self, key: str) -> _NodeEntryProxy:
        return _NodeEntryProxy(self._outputs.get(key) or [], self._run_index)

    def get(self, key: str, default: Any = None) -> Any:
        if key in self._outputs:
            return _NodeEntryProxy(self._outputs[key], self._run_index)
        return default


class _LookupDict(dict):
    """Dict returning empty string on missing attribute/key for $secret / $env."""

    def __init__(self, data: dict[str, str], fallback_env: bool = False) -> None:
        super().__init__(data)
        self._fallback_env = fallback_env

    def get(self, key: str, default: Any = "") -> Any:
        if key in self:
            return super().__getitem__(key)
        if self._fallback_env:
            return os.getenv(key, default)
        return default

    def __getitem__(self, key: str) -> Any:
        return self.get(key, "")


_DOLLAR_VARS = {
    "$json": "_ff_json",
    "$input": "_ff_input",
    "$node": "_ff_node",
    "$now": "_ff_now",
    "$today": "_ff_today",
    "$workflow": "_ff_workflow",
    "$execution": "_ff_execution",
    "$runIndex": "_ff_runIndex",
    "$secret": "_ff_secret",
    "$env": "_ff_env",
    "$vars": "_ff_vars",
    "$date": "_ff_date",
    "$jmespath": "_ff_jmespath",
}
_DOLLAR_RE = re.compile(r"\$(?:json|input|node|now|today|workflow|execution|runIndex|secret|env|vars|date|jmespath)\b")


def _rewrite_dollar_vars(expr: str) -> str:
    """Replace $var tokens with Python identifiers only outside quoted strings."""
    out: list[str] = []
    i = 0
    n = len(expr)
    quote: str | None = None
    buf_start = 0
    while i < n:
        ch = expr[i]
        if quote:
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if ch == quote:
                out.append(expr[buf_start : i + 1])
                buf_start = i + 1
                quote = None
            i += 1
        else:
            if ch in ("'", '"'):
                out.append(_DOLLAR_RE.sub(lambda m: _DOLLAR_VARS[m.group(0)], expr[buf_start:i]))
                buf_start = i
                quote = ch
                i += 1
            else:
                i += 1
    if buf_start < n:
        tail = expr[buf_start:]
        out.append(tail if quote else _DOLLAR_RE.sub(lambda m: _DOLLAR_VARS[m.group(0)], tail))
    return "".join(out)


def _transpile_js_ternary(expr: str) -> str:
    """Transpile top-level JS ternary `cond ? a : b` into Python `((a) if (cond) else (b))`."""
    depth = 0
    quote: str | None = None
    q_idx = -1
    c_idx = -1
    nested_q = 0
    i = 0
    n = len(expr)
    while i < n:
        ch = expr[i]
        if quote:
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if ch == quote:
                quote = None
        else:
            if ch in ("'", '"'):
                quote = ch
            elif ch in "([{":
                depth += 1
            elif ch in ")]}":
                depth = max(0, depth - 1)
            elif depth == 0:
                if ch == "?":
                    if q_idx == -1:
                        q_idx = i
                    else:
                        nested_q += 1
                elif ch == ":" and q_idx != -1:
                    if nested_q == 0:
                        c_idx = i
                        break
                    nested_q -= 1
        i += 1
    if q_idx != -1 and c_idx != -1:
        cond = _transpile_js_ternary(expr[:q_idx].strip())
        yes = _transpile_js_ternary(expr[q_idx + 1 : c_idx].strip())
        no = _transpile_js_ternary(expr[c_idx + 1 :].strip())
        return f"(({yes}) if ({cond}) else ({no}))"
    return expr


def _get_path(obj: Any, path: str, default: Any = None) -> Any:
    if obj is None or not path:
        return default if obj is None else obj
    cur = obj
    for part in str(path).split("."):
        if cur is None:
            return default
        if isinstance(cur, dict):
            cur = cur.get(part)
        elif isinstance(cur, list) and part.isdigit():
            idx = int(part)
            cur = cur[idx] if 0 <= idx < len(cur) else None
        else:
            return default
    return default if cur is None else cur


def _unique(seq: Any) -> list[Any]:
    if not isinstance(seq, (list, tuple, set)):
        return [seq] if seq is not None else []
    out: list[Any] = []
    seen: list[Any] = []
    for x in seq:
        if x not in seen:
            seen.append(x)
            out.append(x)
    return out


def _flatten(seq: Any) -> list[Any]:
    if not isinstance(seq, (list, tuple)):
        return [seq] if seq is not None else []
    out: list[Any] = []
    for x in seq:
        if isinstance(x, list):
            out.extend(x)
        else:
            out.append(x)
    return out


def _coalesce(*args: Any) -> Any:
    for a in args:
        if a is not None and a != "":
            return a
    return None


def _build_functions() -> dict[str, Any]:
    return {
        "_ff_date": lambda v=None: _DateHelper(v),
        "_ff_jmespath": lambda obj, expr: jmespath.search(str(expr), obj),
        "len": lambda x: 0 if x is None else len(x),
        "upper": lambda s: "" if s is None else str(s).upper(),
        "lower": lambda s: "" if s is None else str(s).lower(),
        "strip": lambda s: "" if s is None else str(s).strip(),
        "title": lambda s: "" if s is None else str(s).title(),
        "replace": lambda s, old, new: "" if s is None else str(s).replace(str(old), str(new)),
        "split": lambda s, sep=None: [] if s is None else str(s).split(sep),
        "join": lambda sep, seq: str(sep).join("" if x is None else str(x) for x in (seq or [])),
        "startswith": lambda s, p: False if s is None else str(s).startswith(str(p)),
        "endswith": lambda s, p: False if s is None else str(s).endswith(str(p)),
        "contains": lambda container, item: False if container is None else (str(item) in container if isinstance(container, str) else item in container),
        "round": round,
        "abs": abs,
        "min": min,
        "max": max,
        "sum": lambda seq, start=0: sum((x for x in (seq or []) if x is not None), start),
        "int": lambda x, base=None: int(x) if base is None else int(x, base),
        "float": float,
        "str": lambda x: "" if x is None else str(x),
        "bool": bool,
        "sorted": lambda seq, reverse=False: sorted(seq or [], reverse=reverse),
        "unique": _unique,
        "flatten": _flatten,
        "get": _get_path,
        "coalesce": _coalesce,
        "first": lambda seq: seq[0] if isinstance(seq, (list, tuple)) and seq else None,
        "last": lambda seq: seq[-1] if isinstance(seq, (list, tuple)) and seq else None,
        "keys": lambda d: list(d.keys()) if isinstance(d, dict) else [],
        "values": lambda d: list(d.values()) if isinstance(d, dict) else [],
        "items": lambda d: list(d.items()) if isinstance(d, dict) else [],
    }


SAFE_FUNCTIONS = _build_functions()


def _safe_pow(a: Any, b: Any) -> Any:
    if isinstance(b, (int, float)) and abs(b) > 100:
        raise InvalidExpression("Exponent magnitude capped at 100")
    return a ** b


class _FlowForgeEvaluator(EvalWithCompoundTypes):
    """Safe AST evaluator with None-tolerant dot/index access and strict dunder blocking."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.operators[ast.Pow] = _safe_pow

    def _eval_attribute(self, node: ast.Attribute) -> Any:
        if node.attr.startswith("__"):
            raise InvalidExpression(f"Access to dunder attribute '{node.attr}' is forbidden")
        obj = self._eval(node.value)
        if obj is None:
            return None
        if isinstance(obj, _LookupDict):
            return obj.get(node.attr, "")
        if isinstance(obj, dict):
            return obj.get(node.attr, None)
        if node.attr.startswith("_"):
            raise InvalidExpression(f"Access to private attribute '{node.attr}' is forbidden")
        if isinstance(obj, (_InputProxy, _NodeEntryProxy, _DateHelper)):
            if hasattr(obj, node.attr):
                return getattr(obj, node.attr)
            return None
        # Allow safe read-only string methods (e.g. $json.name.upper())
        if isinstance(obj, str) and node.attr in {"upper", "lower", "strip", "title", "split", "replace", "startswith", "endswith"}:
            return getattr(obj, node.attr)
        raise InvalidExpression(f"Attribute '{node.attr}' is not accessible on {type(obj).__name__}")

    def _eval_subscript(self, node: ast.Subscript) -> Any:
        container = self._eval(node.value)
        if container is None:
            return None
        if isinstance(node.slice, ast.Slice):
            lo = self._eval(node.slice.lower) if node.slice.lower else None
            hi = self._eval(node.slice.upper) if node.slice.upper else None
            st = self._eval(node.slice.step) if node.slice.step else None
            return container[slice(lo, hi, st)]
        key = self._eval(node.slice)
        if isinstance(container, _NodesMapProxy):
            return container[str(key)]
        if isinstance(container, _LookupDict):
            return container.get(str(key), "")
        if isinstance(container, dict):
            return container.get(key, None)
        if isinstance(container, (list, tuple, str)):
            if isinstance(key, int):
                return container[key] if -len(container) <= key < len(container) else None
            return None
        return None


def eval_expr(
    expr: str,
    item: dict[str, Any],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets: dict[str, str],
    *,
    items: list[dict[str, Any]] | None = None,
    run_index: int = 0,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
    field_name: str = "",
) -> Any:
    raw_expr = expr.strip()
    if not raw_expr:
        return ""
    if len(raw_expr) > MAX_EXPR_LEN:
        raise ExpressionError(f"Expression exceeds max length ({MAX_EXPR_LEN})", raw_expr, field_name)

    rewritten = _transpile_js_ternary(_rewrite_dollar_vars(raw_expr))
    try:
        parsed = ast.parse(rewritten, mode="eval")
    except SyntaxError as exc:
        raise ExpressionError(f"Syntax error: {exc.msg}", raw_expr, field_name) from exc

    node_count = sum(1 for _ in ast.walk(parsed))
    if node_count > MAX_AST_NODES:
        raise ExpressionError(f"Expression too complex ({node_count} AST nodes)", raw_expr, field_name)

    all_items = items if items is not None else [item]
    rt_now = (workflow or {}).get("_runtime_now")
    if isinstance(rt_now, datetime):
        now_dt = rt_now if rt_now.tzinfo else rt_now.replace(tzinfo=timezone.utc)
    elif isinstance(rt_now, str) and rt_now.strip():
        iso = rt_now.strip()[:-1] + "+00:00" if rt_now.strip().endswith("Z") else rt_now.strip()
        try:
            parsed_now = datetime.fromisoformat(iso)
            now_dt = parsed_now if parsed_now.tzinfo else parsed_now.replace(tzinfo=timezone.utc)
        except ValueError:
            now_dt = datetime.now(timezone.utc)
    else:
        now_dt = datetime.now(timezone.utc)
    wf_meta = {"id": (workflow or {}).get("id", ""), "name": (workflow or {}).get("name", "")}
    rt_vars = (workflow or {}).get("_runtime_vars")
    vars_dict = dict(rt_vars) if isinstance(rt_vars, dict) else {}

    names: dict[str, Any] = {
        "_ff_json": item if isinstance(item, dict) else {"value": item},
        "_ff_input": _InputProxy(all_items, item if isinstance(item, dict) else {"value": item}),
        "_ff_node": _NodesMapProxy(node_outputs or {}, run_index),
        "_ff_now": now_dt.isoformat(timespec="seconds"),
        "_ff_today": now_dt.strftime("%Y-%m-%d"),
        "_ff_workflow": wf_meta,
        "_ff_execution": {"id": execution_id or ""},
        "_ff_runIndex": run_index,
        "_ff_secret": _LookupDict(secrets or {}, fallback_env=True),
        "_ff_env": _LookupDict(dict(os.environ), fallback_env=False),
        "_ff_vars": _LookupDict(vars_dict, fallback_env=False),
        "None": None,
        "null": None,
        "True": True,
        "true": True,
        "False": False,
        "false": False,
    }

    ev = _FlowForgeEvaluator(functions=SAFE_FUNCTIONS, names=names)
    ev.MAX_POWER = 100
    try:
        val = ev.eval(rewritten)
    except ExpressionError:
        raise
    except Exception as exc:
        raise ExpressionError(str(exc), raw_expr, field_name) from exc

    if isinstance(val, _DateHelper):
        return val.iso()
    return val


def resolve_value(
    value: Any,
    item: dict[str, Any],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets: dict[str, str],
    *,
    items: list[dict[str, Any]] | None = None,
    run_index: int = 0,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
    field_name: str = "",
) -> Any:
    """Recursively resolve {{ ... }} expressions in strings, lists, and dicts."""
    if isinstance(value, str):
        matches = list(EXPR_RE.finditer(value))
        if not matches:
            return value
        # Preserve native Python type if the entire string is a single {{ expr }}
        if len(matches) == 1 and matches[0].span() == (0, len(value)):
            return eval_expr(
                matches[0].group(1),
                item,
                node_outputs,
                secrets,
                items=items,
                run_index=run_index,
                workflow=workflow,
                execution_id=execution_id,
                field_name=field_name,
            )

        def _repl(m: re.Match) -> str:
            val = eval_expr(
                m.group(1),
                item,
                node_outputs,
                secrets,
                items=items,
                run_index=run_index,
                workflow=workflow,
                execution_id=execution_id,
                field_name=field_name,
            )
            return "" if val is None else str(val)

        return EXPR_RE.sub(_repl, value)
    if isinstance(value, list):
        return [
            resolve_value(
                v,
                item,
                node_outputs,
                secrets,
                items=items,
                run_index=run_index,
                workflow=workflow,
                execution_id=execution_id,
                field_name=field_name,
            )
            for v in value
        ]
    if isinstance(value, dict):
        return {
            k: resolve_value(
                v,
                item,
                node_outputs,
                secrets,
                items=items,
                run_index=run_index,
                workflow=workflow,
                execution_id=execution_id,
                field_name=f"{field_name}.{k}" if field_name else str(k),
            )
            for k, v in value.items()
        }
    return value


def validate_expression_template(value: Any) -> list[str]:
    """Statically validate all {{ ... }} expressions inside a string/list/dict without executing them."""
    errors: list[str] = []
    if isinstance(value, str):
        # Detect unbalanced {{ or }} outside valid matches
        stripped_matches = EXPR_RE.sub("", value)
        if "{{" in stripped_matches or "}}" in stripped_matches:
            errors.append("Unbalanced '{{' or '}}' expression delimiter")
        for m in EXPR_RE.finditer(value):
            raw_expr = m.group(1).strip()
            if not raw_expr:
                continue
            if len(raw_expr) > MAX_EXPR_LEN:
                errors.append(f"Expression exceeds max length ({MAX_EXPR_LEN})")
                continue
            rewritten = _transpile_js_ternary(_rewrite_dollar_vars(raw_expr))
            try:
                parsed = ast.parse(rewritten, mode="eval")
            except SyntaxError as exc:
                errors.append(f"Unparseable expression `{{{{ {raw_expr} }}}}`: {exc.msg}")
                continue
            node_count = sum(1 for _ in ast.walk(parsed))
            if node_count > MAX_AST_NODES:
                errors.append(f"Expression `{{{{ {raw_expr} }}}}` too complex ({node_count} AST nodes)")
    elif isinstance(value, list):
        for v in value:
            errors.extend(validate_expression_template(v))
    elif isinstance(value, dict):
        for v in value.values():
            errors.extend(validate_expression_template(v))
    return errors
