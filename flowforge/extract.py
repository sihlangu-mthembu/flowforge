"""A2: Deterministic verification engine for Structured Extraction (quote grounding + numeric normalization + arithmetic checks)."""

from __future__ import annotations

import re
from typing import Any

from flowforge.expressions import eval_expr

_WS_RE = re.compile(r"\s+")
_NUM_TOKEN_RE = re.compile(r"-?(?:R|ZAR|\$|€|£|USD|EUR|GBP)?\s*\d[\d,\s]*(?:\.\d+)?%?", re.I)


def normalize_text(text: str) -> str:
    return _WS_RE.sub(" ", str(text or "")).strip().lower()


def parse_number(val: Any) -> float | None:
    """Parse numeric values with currency symbols, spaces, commas, or percent signs (e.g. 'R1,250,000.00' -> 1250000.0)."""
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    raw = str(val).strip()
    if not raw:
        return None
    cleaned = re.sub(r"^(?:ZAR|USD|EUR|GBP|R|\$|€|£)\s*", "", raw, flags=re.I)
    cleaned = cleaned.replace(",", "").replace(" ", "").rstrip("%")
    try:
        return float(cleaned)
    except ValueError:
        return None


def _value_in_quote(value: Any, quote: str, field_type: str) -> bool:
    if not quote:
        return False
    if field_type in ("number", "float", "int") or isinstance(value, (int, float)):
        target = parse_number(value)
        if target is None:
            return False
        for m in _NUM_TOKEN_RE.finditer(quote):
            cand = parse_number(m.group(0))
            if cand is not None and abs(cand - target) <= max(0.01, abs(target) * 1e-6):
                return True
        return False
    norm_val = normalize_text(str(value))
    norm_q = normalize_text(quote)
    return bool(norm_val) and norm_val in norm_q


def verify_extraction(
    source_text: str,
    extracted: dict[str, Any],
    quotes: dict[str, str],
    schema_fields: list[dict[str, Any]],
    arithmetic_rules: list[str] | None = None,
) -> dict[str, Any]:
    """Deterministically verify extracted fields against source text, quotes, and arithmetic rules.

    Returns:
      {
        "passed": bool,
        "port": "auto" | "review",
        "reasons": [...],
        "fields": {...normalized values...},
        "quotes": {...},
      }
    """
    reasons: list[str] = []
    norm_source = normalize_text(source_text)
    normalized_fields: dict[str, Any] = dict(extracted or {})
    clean_quotes: dict[str, str] = {str(k): str(v) for k, v in (quotes or {}).items() if v is not None}

    for spec in schema_fields:
        fname = str(spec.get("name") or "").strip()
        if not fname:
            continue
        ftype = str(spec.get("type") or "string").lower()
        required = bool(spec.get("required", True))
        raw_val = normalized_fields.get(fname)

        if raw_val is None or (isinstance(raw_val, str) and not raw_val.strip()):
            if required:
                reasons.append(f"Missing required field '{fname}'")
            continue

        # Normalize numbers (e.g. "R1,250,000.00" -> 1250000.0)
        if ftype in ("number", "float", "int"):
            num = parse_number(raw_val)
            if num is None:
                reasons.append(f"Field '{fname}' value '{raw_val}' is not a valid number")
                continue
            normalized_fields[fname] = int(num) if ftype == "int" and num.is_integer() else num

        # Quote grounding check
        q = clean_quotes.get(fname, "").strip()
        if not q:
            reasons.append(f"Field '{fname}' is missing a supporting quote")
            continue
        if normalize_text(q) not in norm_source:
            reasons.append(f"Quote for '{fname}' was not found verbatim in source text")
            continue
        if not _value_in_quote(normalized_fields[fname], q, ftype):
            reasons.append(f"Value '{normalized_fields[fname]}' for '{fname}' does not appear in its quote '{q}'")

    # Arithmetic rule checks (using E1 safe expression evaluator on extracted fields!)
    for raw_rule in (arithmetic_rules or []):
        rule = raw_rule.strip()
        if not rule:
            continue
        # Support clean shorthand like `subtotal + vat == total` with automatic 0.01 rounding tolerance
        eval_rule = rule
        if "==" in rule and "abs(" not in rule and "!=" not in rule and "<=" not in rule and ">=" not in rule:
            lhs, rhs = rule.split("==", 1)
            eval_rule = f"abs(({lhs.strip()}) - ({rhs.strip()})) <= 0.015"
        # Allow referencing bare field names OR $json.field
        prefixed = eval_rule
        for fname in sorted(normalized_fields.keys(), key=len, reverse=True):
            prefixed = re.sub(rf"(?<!\$json\.)\b{re.escape(fname)}\b", f"$json.{fname}", prefixed)
        try:
            ok = bool(eval_expr(prefixed, normalized_fields, {}, {}, field_name=f"rule:{rule}"))
        except Exception as exc:
            reasons.append(f"Arithmetic rule '{rule}' could not be evaluated: {exc}")
            continue
        if not ok:
            reasons.append(f"Arithmetic rule failed: {rule}")

    passed = len(reasons) == 0
    return {
        "passed": passed,
        "port": "auto" if passed else "review",
        "reasons": reasons,
        "fields": normalized_fields,
        "quotes": clean_quotes,
    }
