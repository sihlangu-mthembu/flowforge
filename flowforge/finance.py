"""Part 4 Regulated Finance Nodes: Reconciliation (tolerant matching + SQLite break ageing) & Number-Check."""

from __future__ import annotations

import datetime
import json
import re
from typing import Any

from flowforge.expressions import resolve_value
from flowforge.extract import parse_number

FINANCE_NODE_SPECS: list[dict[str, Any]] = [
    {
        "type": "reconcile_datasets",
        "label": "Reconcile Datasets (Tolerances + Ageing)",
        "category": "Data",
        "color": "#0d9488",
        "icon": "⚖",
        "inputs": ["main"],
        "outputs": ["matched", "breaks", "unmatched_a", "unmatched_b", "escalated"],
        "description": "Reconcile two datasets by key with per-column abs/rel tolerances, SQLite break ageing across runs, and escalation after N days.",
        "fields": [
            {"name": "dataset_a", "label": "Dataset A expression (e.g. {{ $json.internal }})", "kind": "text", "default": "{{ $json.internal }}"},
            {"name": "dataset_b", "label": "Dataset B expression (e.g. {{ $json.custodian }})", "kind": "text", "default": "{{ $json.custodian }}"},
            {"name": "key_field", "label": "Primary key field (e.g. isin, id)", "kind": "text", "default": "isin"},
            {"name": "compare_fields", "label": "Comma-separated numeric/text fields to compare (blank = all common)", "kind": "text", "default": ""},
            {"name": "tolerances", "label": "Per-column tolerances JSON ({col: {abs, rel}})", "kind": "json", "default": "{}"},
            {"name": "default_abs_tol", "label": "Default absolute tolerance", "kind": "number", "default": 0.01},
            {"name": "default_rel_tol", "label": "Default relative tolerance (e.g. 0.001 = 0.1%)", "kind": "number", "default": 0.0},
            {"name": "escalate_after_days", "label": "Escalate breaks aged >= N days to `escalated` port", "kind": "number", "default": 5},
            {"name": "recon_scope", "label": "Break ageing scope key (defaults to workflow_id)", "kind": "text", "default": ""},
        ],
    },
    {
        "type": "number_check",
        "label": "Number-Check (Commentary vs Table)",
        "category": "Logic",
        "color": "#d97706",
        "icon": "🔢",
        "inputs": ["main"],
        "outputs": ["auto", "review"],
        "description": "Trace every number in text (e.g. AI commentary) against a source table within tolerance; unmatched lines route to review.",
        "fields": [
            {"name": "text_field", "label": "Commentary text expression", "kind": "textarea", "default": "{{ $json.commentary }}"},
            {"name": "source_table", "label": "Source data table expression (list of dicts or dict)", "kind": "text", "default": "{{ $json.metrics }}"},
            {"name": "tolerance_rel", "label": "Relative tolerance (default 0.0001 = 0.01%)", "kind": "number", "default": 0.0001},
            {"name": "tolerance_abs", "label": "Absolute tolerance (default 0.01)", "kind": "number", "default": 0.01},
        ],
    },
]

FINANCE_NODE_TYPES = {s["type"] for s in FINANCE_NODE_SPECS}

# Captures currencies (R1,250,000.00 / $450.50 / ZAR 12,000), percentages (12.4%), bps (45 bps), plain numbers (1,234.56)
_NUM_TOKEN_RE = re.compile(
    r"(?:(?:ZAR|USD|EUR|GBP|R|\$|€|£)\s*)?-?\d{1,3}(?:,\d{3})*(?:\.\d+)?(?:\s*(?:%|bps))?|"
    r"(?:(?:ZAR|USD|EUR|GBP|R|\$|€|£)\s*)?-?\d+(?:\.\d+)?(?:\s*(?:%|bps))?",
    re.I,
)
_IGNORE_DATE_RE = re.compile(r"\b(?:19|20)\d{2}[-/]\d{2}[-/]\d{2}\b")
_IGNORE_QUARTER_RE = re.compile(r"\bQ[1-4]\s*(?:20\d{2})?\b|\b(?:20\d{2})\b", re.I)


def _to_float_or_none(val: Any) -> float | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    return parse_number(str(val))


def _collect_source_numbers(source_table: Any) -> list[dict[str, Any]]:
    """Extract all numeric values with their row index & column name from a dict or list of dicts."""
    nums: list[dict[str, Any]] = []
    if isinstance(source_table, dict):
        rows = [source_table]
    elif isinstance(source_table, list):
        rows = [r for r in source_table if isinstance(r, dict)]
    else:
        rows = []
    for ridx, row in enumerate(rows):
        for col, val in row.items():
            fval = _to_float_or_none(val)
            if fval is not None:
                nums.append({"row": ridx, "column": str(col), "value": fval})
    return nums


def check_numbers_against_table(
    text: str,
    source_table: Any,
    *,
    tolerance_rel: float = 0.0001,
    tolerance_abs: float = 0.01,
) -> dict[str, Any]:
    """Trace every quantitative figure in `text` to `source_table` within tolerance. Fail-safe on empty inputs."""
    raw_text = (text or "").strip()
    src_nums = _collect_source_numbers(source_table)
    if not raw_text:
        return {
            "passed": False,
            "verified_figures": [],
            "unmatched_figures": [],
            "reasons": ["Empty commentary text; failing safe to review."],
        }
    if not src_nums:
        return {
            "passed": False,
            "verified_figures": [],
            "unmatched_figures": [],
            "reasons": ["Empty or non-numeric source_table; failing safe to review."],
        }

    verified: list[dict[str, Any]] = []
    unmatched: list[dict[str, Any]] = []
    reasons: list[str] = []

    for line_no, line in enumerate(raw_text.splitlines(), start=1):
        # Strip ISO dates and standalone calendar years / Q1-Q4 labels so they aren't misread as metrics
        cleaned = _IGNORE_DATE_RE.sub(" ", line)
        cleaned = _IGNORE_QUARTER_RE.sub(" ", cleaned)
        for m in _NUM_TOKEN_RE.finditer(cleaned):
            tok = m.group(0).strip()
            if not tok or not any(ch.isdigit() for ch in tok):
                continue
            val = parse_number(re.sub(r"\s*bps$", "", tok, flags=re.I))
            if val is None:
                continue
            # Also allow matching percent-as-decimal (e.g. 12.4% vs 0.124) or raw 12.4
            candidates = [val]
            if "%" in tok:
                candidates.append(val / 100.0)

            match_rec = None
            for sn in src_nums:
                sv = sn["value"]
                for cand in candidates:
                    diff = abs(cand - sv)
                    if diff <= max(tolerance_abs, abs(sv) * tolerance_rel):
                        match_rec = {
                            "line": line_no,
                            "token": tok,
                            "parsed_value": val,
                            "matched_row": sn["row"],
                            "matched_column": sn["column"],
                            "source_value": sv,
                            "diff": round(diff, 6),
                        }
                        break
                if match_rec:
                    break

            if match_rec:
                verified.append(match_rec)
            else:
                unmatched.append({"line": line_no, "token": tok, "parsed_value": val, "line_text": line.strip()})
                reasons.append(f"Line {line_no}: figure '{tok}' ({val}) not found in source table within tolerance.")

    if not verified and not unmatched:
        reasons.append("No figures found in commentary text to verify; routing to review.")

    passed = len(unmatched) == 0 and len(reasons) == 0
    return {
        "passed": passed,
        "verified_figures": verified,
        "unmatched_figures": unmatched,
        "reasons": reasons,
    }


def execute_finance_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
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

    if ntype == "reconcile_datasets":
        first = items[0] if items else {}
        ds_a = _res(cfg.get("dataset_a", "{{ $json.internal }}"), first, 0, "dataset_a")
        ds_b = _res(cfg.get("dataset_b", "{{ $json.custodian }}"), first, 0, "dataset_b")
        if not isinstance(ds_a, list):
            ds_a = []
        if not isinstance(ds_b, list):
            ds_b = []

        key_field = str(cfg.get("key_field") or "isin").strip()
        raw_cmp = str(cfg.get("compare_fields") or "").strip()
        cmp_fields = [f.strip() for f in raw_cmp.split(",") if f.strip()] if raw_cmp else []
        raw_tols = cfg.get("tolerances") or "{}"
        tols = json.loads(raw_tols) if isinstance(raw_tols, str) and raw_tols.strip() else (raw_tols if isinstance(raw_tols, dict) else {})
        def_abs = float(cfg.get("default_abs_tol") if cfg.get("default_abs_tol") is not None else 0.01)
        def_rel = float(cfg.get("default_rel_tol") or 0.0)
        esc_days = max(1, int(cfg.get("escalate_after_days") or 5))
        scope = str(cfg.get("recon_scope") or (workflow or {}).get("id") or node.get("id") or "default").strip()

        # Fail safe (U2): empty datasets never silently report clean match
        if not ds_a and not ds_b:
            return {
                "matched": [],
                "breaks": [{"recon_status": "empty_input", "reason": "Both datasets are empty; failing safe to breaks."}],
                "unmatched_a": [],
                "unmatched_b": [],
                "escalated": [],
            }

        map_a = {str(r.get(key_field)): r for r in ds_a if isinstance(r, dict) and r.get(key_field) is not None}
        map_b = {str(r.get(key_field)): r for r in ds_b if isinstance(r, dict) and r.get(key_field) is not None}

        matched: list[dict[str, Any]] = []
        breaks: list[dict[str, Any]] = []
        unmatched_a: list[dict[str, Any]] = []
        unmatched_b: list[dict[str, Any]] = []
        escalated: list[dict[str, Any]] = []
        now_dt = datetime.datetime.now(datetime.timezone.utc)

        def _age_break(bkey: str, btype: str, details: dict[str, Any]) -> tuple[int, str]:
            if store is None:
                return 0, now_dt.isoformat(timespec="seconds")
            rec = store.touch_recon_break(scope, bkey, btype, details, now_dt=now_dt)
            first_seen = datetime.datetime.fromisoformat(rec["first_seen_at"])
            age = max(0, (now_dt - first_seen).days)
            return age, rec["first_seen_at"]

        for k in sorted(set(map_a) | set(map_b)):
            ra = map_a.get(k)
            rb = map_b.get(k)
            if ra is not None and rb is None:
                age, fs = _age_break(k, "unmatched_a", {"a": ra})
                rec = {key_field: k, "break_type": "unmatched_a", "age_days": age, "first_seen_at": fs, "a": ra}
                unmatched_a.append(rec)
                if age >= esc_days:
                    escalated.append(rec)
                continue
            if rb is not None and ra is None:
                age, fs = _age_break(k, "unmatched_b", {"b": rb})
                rec = {key_field: k, "break_type": "unmatched_b", "age_days": age, "first_seen_at": fs, "b": rb}
                unmatched_b.append(rec)
                if age >= esc_days:
                    escalated.append(rec)
                continue

            cols = cmp_fields or sorted((set(ra.keys()) & set(rb.keys())) - {key_field})
            diffs: dict[str, dict[str, Any]] = {}
            for col in cols:
                va, vb = ra.get(col), rb.get(col)
                fa, fb = _to_float_or_none(va), _to_float_or_none(vb)
                if fa is not None and fb is not None:
                    ctol = tols.get(col) if isinstance(tols.get(col), dict) else {}
                    abs_t = float(ctol.get("abs", def_abs))
                    rel_t = float(ctol.get("rel", def_rel))
                    delta = fa - fb
                    limit = max(abs_t, max(abs(fa), abs(fb)) * rel_t)
                    if abs(delta) > limit:
                        diffs[col] = {"a": fa, "b": fb, "diff": round(delta, 6), "tolerance": round(limit, 6)}
                elif va != vb:
                    diffs[col] = {"a": va, "b": vb, "diff": "value_mismatch"}

            if diffs:
                age, fs = _age_break(k, "value_break", diffs)
                brec = {key_field: k, "break_type": "value_break", "diffs": diffs, "age_days": age, "first_seen_at": fs, "a": ra, "b": rb}
                breaks.append(brec)
                if age >= esc_days:
                    escalated.append(brec)
            else:
                if store is not None:
                    store.resolve_recon_break(scope, k)
                matched.append({**ra, "_recon_matched": True})

        return {
            "matched": matched,
            "breaks": breaks,
            "unmatched_a": unmatched_a,
            "unmatched_b": unmatched_b,
            "escalated": escalated,
        }

    if ntype == "number_check":
        tol_rel = float(cfg.get("tolerance_rel") if cfg.get("tolerance_rel") is not None else 0.0001)
        tol_abs = float(cfg.get("tolerance_abs") if cfg.get("tolerance_abs") is not None else 0.01)
        auto_out: list[dict[str, Any]] = []
        review_out: list[dict[str, Any]] = []
        for idx, it in enumerate(items):
            txt = str(_res(cfg.get("text_field", "{{ $json.commentary }}"), it, idx, "text_field") or "")
            tbl = _res(cfg.get("source_table", "{{ $json.metrics }}"), it, idx, "source_table")
            chk = check_numbers_against_table(txt, tbl, tolerance_rel=tol_rel, tolerance_abs=tol_abs)
            rec = {**it, "number_check_passed": chk["passed"], **chk}
            (auto_out if chk["passed"] else review_out).append(rec)
        return {"auto": auto_out, "review": review_out}

    raise ValueError(f"Unknown finance node type: {ntype}")
