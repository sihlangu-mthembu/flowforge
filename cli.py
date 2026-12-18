"""FlowForge headless CLI runner for CI/CD, cron jobs, and local automation."""

from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import sys
from pathlib import Path
from typing import Any

from flowforge.engine import run_workflow
from flowforge.evals import run_workflow_evals
from flowforge.exporter import export_workflow_to_databricks, export_workflow_to_python
from flowforge.importer import import_n8n_workflow
from flowforge.linter import lint_workflow
from flowforge.ops import create_backup_archive, is_encrypted_backup, restore_backup_archive
from flowforge.seed import seed_if_empty
from flowforge.storage import DEFAULT_DB, Store, canonical_workflow_json
from flowforge.tools import import_workbench_catalog


def _load_store(db: str | None) -> Store:
    store = Store(Path(db) if db else DEFAULT_DB)
    seed_if_empty(store)
    return store


def cmd_list(args: argparse.Namespace) -> int:
    store = _load_store(args.db)
    for wf in store.list_workflows():
        state = "ACTIVE" if wf.get("active") else "idle"
        print(f"{wf['id']:28s}  [{state:6s}]  {len(wf.get('nodes', [])):2d} nodes  {wf['name']}")
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    store = _load_store(args.db)
    target = args.target
    path = Path(target)
    from_db = False
    if path.exists() and path.is_file():
        wf: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        wf.setdefault("id", path.stem)
        wf.setdefault("name", path.stem)
    else:
        wf_found = store.get_workflow(target)
        if not wf_found:
            print(f"Error: workflow '{target}' not found in DB or as a JSON file.", file=sys.stderr)
            return 2
        wf = wf_found
        from_db = True

    payload = json.loads(args.payload) if args.payload else None
    rec = asyncio.run(
        run_workflow(
            wf,
            store.get_secrets_map(),
            trigger_type="simulate" if getattr(args, "simulate", False) else "cli",
            trigger_payload=payload,
            store=store,
            simulate=bool(getattr(args, "simulate", False)),
        )
    )
    if from_db:
        rec = store.save_execution(rec)
    print(json.dumps(rec, indent=2))
    return 0 if rec["status"] == "success" else 1


def cmd_export(args: argparse.Namespace) -> int:
    store = _load_store(args.db)
    wf = store.get_workflow(args.workflow_id)
    if not wf:
        print(f"Error: workflow '{args.workflow_id}' not found.", file=sys.stderr)
        return 2
    text = canonical_workflow_json(wf)
    if args.output:
        Path(args.output).write_text(text, encoding="utf-8", newline="\n")
        print(f"Exported {wf['id']} -> {args.output}")
    else:
        print(text, end="")
    return 0


def cmd_export_all(args: argparse.Namespace) -> int:
    """E8: Export every workflow as canonical sorted-key JSON for clean git diffs."""
    store = _load_store(args.db)
    out_dir = Path(args.directory)
    out_dir.mkdir(parents=True, exist_ok=True)
    wfs = sorted(store.list_workflows(), key=lambda w: w["id"])
    for wf in wfs:
        target = out_dir / f"{wf['id']}.json"
        target.write_text(canonical_workflow_json(wf), encoding="utf-8", newline="\n")
    print(f"Exported {len(wfs)} workflows -> {out_dir}")
    return 0


def cmd_import_all(args: argparse.Namespace) -> int:
    """E8: Import all canonical workflow JSON files from a directory back into SQLite."""
    store = Store(Path(args.db) if args.db else DEFAULT_DB)
    in_dir = Path(args.directory)
    if not in_dir.exists() or not in_dir.is_dir():
        print(f"Error: directory not found: {in_dir}", file=sys.stderr)
        return 2
    count = 0
    for jf in sorted(in_dir.glob("*.json")):
        raw = json.loads(jf.read_text(encoding="utf-8"))
        if isinstance(raw, dict) and "nodes" in raw:
            raw.setdefault("id", jf.stem)
            store.save_workflow(raw)
            count += 1
    print(f"Imported {count} workflows from {in_dir}")
    return 0


def cmd_import(args: argparse.Namespace) -> int:
    store = _load_store(args.db)
    raw = json.loads(Path(args.file).read_text(encoding="utf-8"))
    converted = import_n8n_workflow(raw)
    saved = store.save_workflow(converted)
    print(f"Imported '{saved['name']}' as {saved['id']} ({len(saved['nodes'])} nodes)")
    return 0


def cmd_lint(args: argparse.Namespace) -> int:
    """Phase 6.4: Lint one or all workflows (exits 1 if any error-severity issue is found)."""
    store = _load_store(args.db)
    wfs = [store.get_workflow(args.workflow_id)] if args.workflow_id else store.list_workflows()
    wfs = [w for w in wfs if w]
    reports = [lint_workflow(w) for w in wfs]
    print(json.dumps(reports, indent=2))
    return 0 if all(r["passed"] for r in reports) else 1


def cmd_verify(args: argparse.Namespace) -> int:
    """Phase 6.2: Verify tamper-evident execution audit hash chain."""
    store = Store(Path(args.db) if args.db else DEFAULT_DB)
    res = store.verify_audit_chain()
    print(json.dumps(res, indent=2))
    return 0 if res["valid"] else 1


def cmd_eval(args: argparse.Namespace) -> int:
    """A7 / Phase 6.5: Run workflow regression/eval test cases and gate CI by min_score."""
    store = _load_store(args.db)
    rep = asyncio.run(run_workflow_evals(store, args.workflow_id, min_score=float(args.min_score)))
    print(json.dumps(rep, indent=2))
    return 0 if rep["gate_passed"] else 1


def cmd_export_python(args: argparse.Namespace) -> int:
    """Phase 6.6: Export workflow as a standalone asyncio Python script."""
    store = _load_store(args.db)
    wf = store.get_workflow(args.workflow_id)
    if not wf:
        print(f"Error: workflow '{args.workflow_id}' not found.", file=sys.stderr)
        return 2
    code = export_workflow_to_python(wf)
    if args.output:
        Path(args.output).write_text(code, encoding="utf-8", newline="\n")
        print(f"Exported standalone Python script -> {args.output}")
    else:
        print(code)
    return 0


def cmd_export_databricks(args: argparse.Namespace) -> int:
    """Step 4: Export workflow as a Databricks Python notebook / job task."""
    store = _load_store(args.db)
    wf = store.get_workflow(args.workflow_id)
    if not wf:
        print(f"Error: workflow '{args.workflow_id}' not found.", file=sys.stderr)
        return 2
    code = export_workflow_to_databricks(wf, secret_scope=args.secret_scope)
    if args.output:
        Path(args.output).write_text(code, encoding="utf-8", newline="\n")
        print(f"Exported Databricks notebook job -> {args.output}")
    else:
        print(code)
    return 0


def cmd_tools_import_catalog(args: argparse.Namespace) -> int:
    res = import_workbench_catalog(
        Path(args.catalog),
        plugins_dir=Path(args.plugins_dir) if args.plugins_dir else None,
    )
    print(json.dumps(res, indent=2))
    return 0


def cmd_backup(args: argparse.Namespace) -> int:
    """O: Create a backup snapshot (with SHA-256 corruption check). Excludes .vault.key by default."""
    store = Store(Path(args.db) if args.db else DEFAULT_DB)
    passphrase: str | None = None
    if args.include_key:
        pw1 = getpass.getpass("Enter passphrase to encrypt full backup (with .vault.key): ")
        pw2 = getpass.getpass("Confirm passphrase: ")
        if not pw1 or pw1 != pw2:
            print("Error: passphrase cannot be empty and both entries must match.", file=sys.stderr)
            return 2
        passphrase = pw1
    res = create_backup_archive(store, Path(args.output), include_key=bool(args.include_key), passphrase=passphrase)
    print(json.dumps(res, indent=2))
    return 0


def cmd_restore(args: argparse.Namespace) -> int:
    """O: Run SHA-256 corruption check and safely restore a FlowForge backup (keeps pre_restore copy)."""
    target_dir = Path(args.data_dir) if args.data_dir else DEFAULT_DB.parent
    archive_path = Path(args.archive)
    passphrase: str | None = None
    if is_encrypted_backup(archive_path):
        passphrase = getpass.getpass("Enter passphrase to decrypt backup: ")
    try:
        res = restore_backup_archive(archive_path, target_dir, passphrase=passphrase, force=bool(args.force))
    except FileExistsError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(res, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="flowforge", description="FlowForge headless workflow CLI")
    parser.add_argument("--db", default=None, help="Path to FlowForge SQLite database")
    sub = parser.add_subparsers(dest="command", required=True)

    p_list = sub.add_parser("list", help="List workflows in the local database")
    p_list.set_defaults(func=cmd_list)

    p_run = sub.add_parser("run", help="Run a workflow by ID or JSON file path")
    p_run.add_argument("target", help="Workflow ID or path to workflow .json")
    p_run.add_argument("--payload", default=None, help="Optional JSON trigger payload")
    p_run.add_argument("--simulate", action="store_true", help="Dry-run without side effects (Phase 6)")
    p_run.set_defaults(func=cmd_run)

    p_lint = sub.add_parser("lint", help="Lint one or all workflows for security/governance issues")
    p_lint.add_argument("workflow_id", nargs="?", default=None, help="Optional workflow ID")
    p_lint.set_defaults(func=cmd_lint)

    p_ver = sub.add_parser("verify", help="Verify tamper-evident execution audit hash chain")
    p_ver.set_defaults(func=cmd_verify)

    p_eval = sub.add_parser("eval", help="Run saved regression/eval cases for a workflow")
    p_eval.add_argument("workflow_id", help="Workflow ID to evaluate")
    p_eval.add_argument("--min-score", type=float, default=1.0, help="Minimum pass score (0.0-1.0)")
    p_eval.set_defaults(func=cmd_eval)

    p_exppy = sub.add_parser("export-python", help="Export a workflow to a standalone asyncio Python script")
    p_exppy.add_argument("workflow_id", help="Workflow ID to export")
    p_exppy.add_argument("-o", "--output", default=None, help="Output .py file path")
    p_exppy.set_defaults(func=cmd_export_python)

    p_expdb = sub.add_parser("export-databricks", help="Export a workflow as a Databricks Python notebook job")
    p_expdb.add_argument("workflow_id", help="Workflow ID to export")
    p_expdb.add_argument("-o", "--output", default=None, help="Output .py notebook file path")
    p_expdb.add_argument("--secret-scope", default="flowforge", help="Databricks secret scope name")
    p_expdb.set_defaults(func=cmd_export_databricks)

    p_exp = sub.add_parser("export", help="Export a workflow as canonical JSON")
    p_exp.add_argument("workflow_id", help="Workflow ID to export")
    p_exp.add_argument("-o", "--output", default=None, help="Output file path")
    p_exp.set_defaults(func=cmd_export)

    p_exp_all = sub.add_parser("export-all", help="Export all workflows into a git-friendly directory")
    p_exp_all.add_argument("directory", help="Target directory (e.g. ./workflows)")
    p_exp_all.set_defaults(func=cmd_export_all)

    p_imp_all = sub.add_parser("import-all", help="Import all canonical workflow JSON files from a directory")
    p_imp_all.add_argument("directory", help="Source directory (e.g. ./workflows)")
    p_imp_all.set_defaults(func=cmd_import_all)

    p_imp = sub.add_parser("import", help="Import an n8n workflow JSON into SQLite")
    p_imp.add_argument("file", help="Path to n8n .json file")
    p_imp.set_defaults(func=cmd_import)

    p_tools = sub.add_parser("tools", help="Manage allowlisted workbench tools")
    tools_sub = p_tools.add_subparsers(dest="tools_cmd", required=True)
    p_tcat = tools_sub.add_parser("import-catalog", help="Import workbench/catalog/tools.yaml into palette nodes")
    p_tcat.add_argument("catalog", help="Path to tools.yaml or tools.json")
    p_tcat.add_argument("--plugins-dir", default=None, help="Optional target plugins directory")
    p_tcat.set_defaults(func=cmd_tools_import_catalog)

    p_bkp = sub.add_parser("backup", help="Create a backup snapshot (SHA-256 corruption check; excludes .vault.key by default)")
    p_bkp.add_argument("output", help="Target backup file path")
    p_bkp.add_argument("--include-key", action="store_true", help="Include .vault.key in a passphrase-encrypted full backup (prompted at terminal)")
    p_bkp.set_defaults(func=cmd_backup)

    p_rst = sub.add_parser("restore", help="Check corruption manifest and restore a backup into a data directory")
    p_rst.add_argument("archive", help="Source backup file path")
    p_rst.add_argument("--data-dir", default=None, help="Target data directory (defaults to ./data)")
    p_rst.add_argument("--force", action="store_true", help="Allow restoring over existing data (saves a pre_restore_<timestamp> copy first)")
    p_rst.set_defaults(func=cmd_restore)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
