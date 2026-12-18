"""Part 3 (O) & Part 4 (Value Meter / Control Mapping): Metrics (p50/p95), Opportunity Tracker CSV, Backup & Restore."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import sqlite3
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (pct / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return round(s[lo], 2)
    return round(s[lo] + (s[hi] - s[lo]) * (k - lo), 2)


def compute_operations_metrics(store: Any) -> dict[str, Any]:
    """Compute per-workflow & global runs, failures, p50/p95 duration, AI cost, hours saved & control tags."""
    wfs = {w["id"]: w for w in store.list_workflows()}
    impact = store.get_impact_summary()
    impact_by_wf = {row["workflow_id"]: row for row in (impact.get("by_workflow") or [])}

    with store._conn() as conn:
        exec_rows = conn.execute(
            "SELECT workflow_id, workflow_name, status, duration_ms FROM executions ORDER BY started_at DESC LIMIT 2000"
        ).fetchall()

    grouped: dict[str, list[dict[str, Any]]] = {}
    all_durations: list[float] = []
    total_runs = 0
    total_failures = 0
    for r in exec_rows:
        rec = dict(r)
        grouped.setdefault(rec["workflow_id"], []).append(rec)
        all_durations.append(float(rec["duration_ms"] or 0.0))
        total_runs += 1
        if rec["status"] == "error":
            total_failures += 1

    per_wf: list[dict[str, Any]] = []
    for wf_id in sorted(set(wfs.keys()) | set(grouped.keys())):
        wf = wfs.get(wf_id) or {}
        runs = grouped.get(wf_id) or []
        durs = [float(r["duration_ms"] or 0.0) for r in runs]
        fails = sum(1 for r in runs if r["status"] == "error")
        imp = impact_by_wf.get(wf_id) or {}
        mins_before_per_run = float(((wf.get("settings") or {}).get("minutes_saved_per_run")) or 0.0)
        hours_before = round((mins_before_per_run * len(runs)) / 60.0, 3)
        hours_after = round(sum(durs) / 3_600_000.0, 5)
        controls = list((wf.get("settings") or {}).get("controls") or [])
        per_wf.append(
            {
                "workflow_id": wf_id,
                "workflow_name": wf.get("name") or (runs[0]["workflow_name"] if runs else wf_id),
                "runs": len(runs),
                "failures": fails,
                "failure_rate": round(fails / len(runs), 4) if runs else 0.0,
                "p50_ms": _percentile(durs, 50),
                "p95_ms": _percentile(durs, 95),
                "items_processed": int(imp.get("items_processed") or 0),
                "errors_caught": int(imp.get("errors_caught") or 0),
                "ai_cost_usd": round(float(imp.get("ai_cost_usd") or 0.0), 6),
                "hours_before": hours_before,
                "hours_after": hours_after,
                "hours_saved": round(float(imp.get("hours_saved") or 0.0), 3),
                "controls": controls,
            }
        )

    return {
        "totals": {
            "runs": total_runs,
            "failures": total_failures,
            "failure_rate": round(total_failures / total_runs, 4) if total_runs else 0.0,
            "p50_ms": _percentile(all_durations, 50),
            "p95_ms": _percentile(all_durations, 95),
            "hours_saved": impact["totals"]["hours_saved"],
            "ai_cost_usd": impact["totals"]["ai_cost_usd"],
            "errors_caught": impact["totals"]["errors_caught"],
            "items_processed": impact["totals"]["items_processed"],
        },
        "by_workflow": per_wf,
    }


def export_opportunity_tracker_csv(store: Any) -> str:
    """Export Value Meter rows in Opportunity Tracker CSV layout."""
    metrics = compute_operations_metrics(store)
    buf = io.StringIO()
    cols = [
        "workflow_id",
        "workflow_name",
        "runs",
        "failures",
        "p50_ms",
        "p95_ms",
        "hours_before",
        "hours_after",
        "hours_saved",
        "errors_caught",
        "ai_cost_usd",
        "controls",
    ]
    w = csv.DictWriter(buf, fieldnames=cols)
    w.writeheader()
    for row in metrics["by_workflow"]:
        w.writerow({k: ("; ".join(row[k]) if k == "controls" else row.get(k, "")) for k in cols})
    return buf.getvalue()


def create_backup_archive(store: Any, out_zip_path: Path) -> dict[str, Any]:
    """O: Safely snapshot SQLite DB (consistent sqlite3 backup), .vault.key, tools.toml & policies.toml into a zip."""
    out_path = Path(out_zip_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    files: dict[str, bytes] = {}

    with tempfile.TemporaryDirectory(prefix="ff_bkp_") as tmp:
        snap_db = Path(tmp) / "flowforge.db"
        src = sqlite3.connect(store.db_path)
        dst = sqlite3.connect(snap_db)
        try:
            src.backup(dst)
        finally:
            dst.close()
            src.close()
        files["flowforge.db"] = snap_db.read_bytes()

    if store.key_path.exists():
        files[".vault.key"] = store.key_path.read_bytes()
    for cfg_name in ("tools.toml", "policies.toml"):
        p = ROOT_DIR / cfg_name
        if p.exists():
            files[cfg_name] = p.read_bytes()

    manifest = {
        "schema": "flowforge.backup.v1",
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "files_sha256": {k: hashlib.sha256(v).hexdigest() for k, v in sorted(files.items())},
    }
    files["backup_manifest.json"] = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")

    with zipfile.ZipFile(out_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for fname in sorted(files.keys()):
            zf.writestr(fname, files[fname])
    return {"backup_path": str(out_path), "files": sorted(files.keys()), "bytes": out_path.stat().st_size}


def restore_backup_archive(backup_zip_path: Path, target_data_dir: Path) -> dict[str, Any]:
    """O: Verify SHA-256 manifest and restore SQLite DB + .vault.key into target_data_dir."""
    bpath = Path(backup_zip_path)
    if not bpath.exists():
        raise FileNotFoundError(f"Backup archive not found: {bpath}")
    tdir = Path(target_data_dir)
    tdir.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(bpath, "r") as zf:
        manifest = json.loads(zf.read("backup_manifest.json").decode("utf-8"))
        for fname, expected_sha in (manifest.get("files_sha256") or {}).items():
            raw = zf.read(fname)
            actual_sha = hashlib.sha256(raw).hexdigest()
            if actual_sha != expected_sha:
                raise ValueError(f"Backup integrity check failed for '{fname}' (SHA-256 mismatch)")

        restored: list[str] = []
        for core_name in ("flowforge.db", ".vault.key"):
            if core_name in zf.namelist():
                (tdir / core_name).write_bytes(zf.read(core_name))
                restored.append(core_name)
    return {"restored_dir": str(tdir), "restored_files": restored, "verified": True}
