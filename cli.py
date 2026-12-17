"""FlowForge headless CLI runner for CI/CD, cron jobs, and local automation."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any

from flowforge.engine import run_workflow
from flowforge.importer import import_n8n_workflow
from flowforge.seed import seed_if_empty
from flowforge.storage import DEFAULT_DB, Store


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
            trigger_type="cli",
            trigger_payload=payload,
            store=store,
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
    text = json.dumps(wf, indent=2)
    if args.output:
        Path(args.output).write_text(text, encoding="utf-8")
        print(f"Exported {wf['id']} -> {args.output}")
    else:
        print(text)
    return 0


def cmd_import(args: argparse.Namespace) -> int:
    store = _load_store(args.db)
    raw = json.loads(Path(args.file).read_text(encoding="utf-8"))
    converted = import_n8n_workflow(raw)
    saved = store.save_workflow(converted)
    print(f"Imported '{saved['name']}' as {saved['id']} ({len(saved['nodes'])} nodes)")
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
    p_run.set_defaults(func=cmd_run)

    p_exp = sub.add_parser("export", help="Export a workflow as JSON")
    p_exp.add_argument("workflow_id", help="Workflow ID to export")
    p_exp.add_argument("-o", "--output", default=None, help="Output file path")
    p_exp.set_defaults(func=cmd_export)

    p_imp = sub.add_parser("import", help="Import an n8n workflow JSON into SQLite")
    p_imp.add_argument("file", help="Path to n8n .json file")
    p_imp.set_defaults(func=cmd_import)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
