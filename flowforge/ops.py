"""Part 3 (O) & Part 4 (Value Meter / Control Mapping): Metrics (p50/p95), Opportunity Tracker CSV, Backup & Restore."""

from __future__ import annotations

import base64
import csv
import hashlib
import io
import json
import math
import os
import shutil
import sqlite3
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cryptography.fernet import Fernet, InvalidToken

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


_SCRYPT_N = 2**14
_SCRYPT_R = 8
_SCRYPT_P = 1


def _derive_fernet_key(passphrase: str, salt: bytes, *, n: int = _SCRYPT_N, r: int = _SCRYPT_R, p: int = _SCRYPT_P) -> bytes:
    raw = hashlib.scrypt(passphrase.encode("utf-8"), salt=salt, n=n, r=r, p=p, dklen=32)
    return base64.urlsafe_b64encode(raw)


def is_encrypted_backup(backup_path: Path) -> bool:
    """Return True if backup_path is a passphrase-encrypted FlowForge backup envelope."""
    p = Path(backup_path)
    if not p.exists():
        return False
    head = p.read_bytes()[:256]
    return b"flowforge.backup.encrypted.v1" in head


def create_backup_archive(
    store: Any,
    out_zip_path: Path,
    *,
    include_key: bool = False,
    passphrase: str | None = None,
) -> dict[str, Any]:
    """O / Security Fix 3: Snapshot SQLite DB + configs with SHA-256 corruption check.

    By default (.vault.key is NOT included) so secrets encrypted in SQLite cannot be decrypted
    from the backup file alone. Pass include_key=True with a passphrase to produce an encrypted
    full backup (scrypt + Fernet) containing both the DB and .vault.key.
    """
    if include_key and not (passphrase and passphrase.strip()):
        raise ValueError("Passphrase is required when include_key=True so .vault.key is never stored in plaintext.")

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

    if include_key and store.key_path.exists():
        files[".vault.key"] = store.key_path.read_bytes()
    for cfg_name in ("tools.toml", "policies.toml"):
        p = ROOT_DIR / cfg_name
        if p.exists():
            files[cfg_name] = p.read_bytes()

    manifest = {
        "schema": "flowforge.backup.v1",
        "purpose": "SHA-256 corruption check (integrity of archived files, not tamper-proof authentication)",
        "includes_key": bool(include_key and ".vault.key" in files),
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "files_sha256": {k: hashlib.sha256(v).hexdigest() for k, v in sorted(files.items())},
    }
    files["backup_manifest.json"] = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")

    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for fname in sorted(files.keys()):
            zf.writestr(fname, files[fname])
    zip_bytes = zip_buf.getvalue()

    if include_key:
        salt = os.urandom(16)
        fkey = _derive_fernet_key(passphrase or "", salt)
        token = Fernet(fkey).encrypt(zip_bytes)
        envelope = {
            "schema": "flowforge.backup.encrypted.v1",
            "kdf": "scrypt",
            "n": _SCRYPT_N,
            "r": _SCRYPT_R,
            "p": _SCRYPT_P,
            "salt_b64": base64.b64encode(salt).decode("ascii"),
            "ciphertext_b64": base64.b64encode(token).decode("ascii"),
        }
        out_path.write_text(json.dumps(envelope, indent=2), encoding="utf-8")
        return {
            "backup_path": str(out_path),
            "encrypted": True,
            "includes_key": True,
            "files": sorted(files.keys()),
            "bytes": out_path.stat().st_size,
            "note": "Encrypted full backup (scrypt + Fernet) containing DB and .vault.key.",
        }

    out_path.write_bytes(zip_bytes)
    return {
        "backup_path": str(out_path),
        "encrypted": False,
        "includes_key": False,
        "files": sorted(files.keys()),
        "bytes": out_path.stat().st_size,
        "note": "The vault key (.vault.key) is not in this backup; store it separately.",
    }


def restore_backup_archive(
    backup_zip_path: Path,
    target_data_dir: Path,
    *,
    passphrase: str | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """O / Security Fix 3: Run SHA-256 corruption check and safely restore into target_data_dir.

    Refuses to overwrite an existing non-empty data directory unless force=True.
    When overwriting with force=True, copies existing flowforge.db and .vault.key into
    <target_data_dir>/pre_restore_<timestamp>/ first.
    """
    bpath = Path(backup_zip_path)
    if not bpath.exists():
        raise FileNotFoundError(f"Backup archive not found: {bpath}")
    tdir = Path(target_data_dir)
    tdir.mkdir(parents=True, exist_ok=True)

    existing_core = [name for name in ("flowforge.db", ".vault.key") if (tdir / name).exists()]
    if existing_core and not force:
        raise FileExistsError(
            f"Refusing to overwrite existing data in '{tdir}' ({', '.join(existing_core)}). "
            "Pass --force to overwrite (a pre_restore_<timestamp> backup copy will be kept)."
        )

    raw_archive = bpath.read_bytes()
    encrypted = False
    if is_encrypted_backup(bpath):
        encrypted = True
        if not passphrase:
            raise ValueError("This backup is encrypted; a passphrase is required to restore it.")
        env = json.loads(raw_archive.decode("utf-8"))
        salt = base64.b64decode(env["salt_b64"])
        fkey = _derive_fernet_key(
            passphrase,
            salt,
            n=int(env.get("n", _SCRYPT_N)),
            r=int(env.get("r", _SCRYPT_R)),
            p=int(env.get("p", _SCRYPT_P)),
        )
        try:
            zip_bytes = Fernet(fkey).decrypt(base64.b64decode(env["ciphertext_b64"]))
        except InvalidToken as exc:
            raise ValueError("Invalid backup passphrase or corrupted encrypted backup.") from exc
    else:
        zip_bytes = raw_archive

    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
        manifest = json.loads(zf.read("backup_manifest.json").decode("utf-8"))
        for fname, expected_sha in (manifest.get("files_sha256") or {}).items():
            raw = zf.read(fname)
            actual_sha = hashlib.sha256(raw).hexdigest()
            if actual_sha != expected_sha:
                raise ValueError(f"Backup corruption check failed for '{fname}' (SHA-256 mismatch)")

        pre_restore_dir: str | None = None
        if existing_core:
            ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            snap_dir = tdir / f"pre_restore_{ts}"
            snap_dir.mkdir(parents=True, exist_ok=True)
            for name in existing_core:
                shutil.copy2(tdir / name, snap_dir / name)
            pre_restore_dir = str(snap_dir)

        restored: list[str] = []
        for core_name in ("flowforge.db", ".vault.key"):
            if core_name in zf.namelist():
                (tdir / core_name).write_bytes(zf.read(core_name))
                restored.append(core_name)

    return {
        "restored_dir": str(tdir),
        "restored_files": restored,
        "encrypted": encrypted,
        "pre_restore_backup": pre_restore_dir,
        "corruption_check_passed": True,
    }
