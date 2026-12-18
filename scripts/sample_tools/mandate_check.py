"""Sample CLI tool checking investment mandate concentration caps (0=ok, 1=warn, 2=blocked). Fail-safe on missing input."""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    args = ap.parse_args()

    items = json.loads(Path(args.input).read_text(encoding="utf-8"))
    first = items[0] if isinstance(items, list) and items and isinstance(items[0], dict) else (items if isinstance(items, dict) else {})
    raw_weight = first.get("max_single_issuer_pct")
    if not first or raw_weight is None or raw_weight == "":
        report = {
            "mandate_status": "warn",
            "max_single_issuer_pct": None,
            "mandate_cap_pct": first.get("mandate_cap_pct", 10.0) if isinstance(first, dict) else 10.0,
            "breach_reason": "Missing or empty input ('max_single_issuer_pct' not provided); failing safe to warn.",
        }
        Path(args.output).write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(json.dumps(report))
        return 1

    max_weight = float(raw_weight)
    limit_pct = float(first.get("mandate_cap_pct", 10.0))

    if max_weight > limit_pct:
        rc = 2
        status = "blocked"
        breach = f"Single-issuer weight {max_weight:.1f}% exceeds mandate cap {limit_pct:.1f}%"
    elif max_weight >= limit_pct * 0.9:
        rc = 1
        status = "warn"
        breach = f"Single-issuer weight {max_weight:.1f}% approaching cap {limit_pct:.1f}%"
    else:
        rc = 0
        status = "ok"
        breach = ""

    report = {
        "mandate_status": status,
        "max_single_issuer_pct": max_weight,
        "mandate_cap_pct": limit_pct,
        "breach_reason": breach,
    }
    Path(args.output).write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
