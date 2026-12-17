"""Sample CLI tool following the 0=ok / 1=warn / 2=blocked governance contract."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    args = ap.parse_args()

    items = json.loads(Path(args.input).read_text(encoding="utf-8"))
    if not isinstance(items, list):
        items = [items]

    warnings: list[str] = []
    blockers: list[str] = []
    for idx, row in enumerate(items):
        if not isinstance(row, dict):
            continue
        if not row.get("fund"):
            warnings.append(f"Row {idx}: missing 'fund' name")
        nav = row.get("nav")
        if nav is not None and float(nav) <= 0:
            blockers.append(f"Row {idx}: non-positive NAV ({nav})")

    rc = 2 if blockers else (1 if warnings else 0)
    report = {
        "dq_status": "blocked" if rc == 2 else ("warn" if rc == 1 else "ok"),
        "dq_checked_rows": len(items),
        "dq_warnings": warnings,
        "dq_blockers": blockers,
    }
    Path(args.output).write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
