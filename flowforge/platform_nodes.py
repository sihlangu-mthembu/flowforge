"""Steps 3 & 4: pipeline_run (bridge to nightly pipeline repo) & databricks_sql (governed Databricks SQL)."""

from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
import tempfile
from pathlib import Path
from typing import Any

from flowforge.binary import save_binary
from flowforge.doc_sql_nodes import _FORBIDDEN_SQL_RE, _READONLY_SQL_RE, _strip_sql_string_literals
from flowforge.expressions import resolve_value
from flowforge.tools import _build_restricted_env, _resolve_cli_binary

WORKSPACE_DIR = Path(__file__).resolve().parent.parent / "data" / "workspace"

PLATFORM_NODE_SPECS: list[dict[str, Any]] = [
    {
        "type": "pipeline_run",
        "label": "Pipeline Run (Nightly Runner)",
        "category": "Actions",
        "color": "#ea580c",
        "icon": "⛓",
        "inputs": ["main"],
        "outputs": ["ok", "review", "error"],
        "description": "Runs `pipeline run <file> --out summary.md`, parses the step table, and routes WARN/BLOCKED steps (with outputs attached) to `review`.",
        "fields": [
            {"name": "pipeline_file", "label": "Path to pipeline.toml (or workspace filename)", "kind": "text", "default": "pipeline.toml"},
            {"name": "working_dir", "label": "Optional working directory (defaults to pipeline_file parent)", "kind": "text", "default": ""},
            {"name": "timeout_s", "label": "Timeout (seconds)", "kind": "number", "default": 300},
        ],
    },
    {
        "type": "databricks_sql",
        "label": "Databricks SQL (Governed Tables)",
        "category": "Actions",
        "color": "#dc2626",
        "icon": "🧱",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Read governed Databricks tables via databricks-sql-connector (token from vault, read-only by default; supports local SQLite mock for offline testing).",
        "fields": [
            {"name": "server_hostname", "label": "Databricks Server Hostname (e.g. adb-123.azuredatabricks.net)", "kind": "text", "default": ""},
            {"name": "http_path", "label": "SQL Warehouse HTTP Path (/sql/1.0/warehouses/...)", "kind": "text", "default": ""},
            {"name": "access_token", "label": "Access Token (use {{ $secret.DATABRICKS_TOKEN }})", "kind": "text", "default": "{{ $secret.DATABRICKS_TOKEN }}"},
            {"name": "credential", "label": "Or Bearer credential name from vault", "kind": "text", "default": ""},
            {"name": "catalog", "label": "Catalog (optional)", "kind": "text", "default": ""},
            {"name": "schema", "label": "Schema (optional)", "kind": "text", "default": ""},
            {"name": "read_only", "label": "Read-only mode (default True — blocks writes/DDL)", "kind": "boolean", "default": True},
            {"name": "query", "label": "SQL query", "kind": "code", "default": "SELECT 1 AS ok"},
            {"name": "params", "label": "Optional positional params JSON array", "kind": "json", "default": "[]"},
            {"name": "mock_sqlite_db", "label": "Optional local workspace SQLite DB (for offline testing without Databricks)", "kind": "text", "default": ""},
        ],
    },
]

PLATFORM_NODE_TYPES = {s["type"] for s in PLATFORM_NODE_SPECS}

_MD_TABLE_ROW_RE = re.compile(r"^\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|\s*([^|]*?)\s*\|")


def parse_pipeline_step_table(text: str) -> list[dict[str, Any]]:
    """Parse `| Step | Status | Exit |` rows from `pipeline run` stdout or summary.md."""
    steps: list[dict[str, Any]] = []
    for line in (text or "").splitlines():
        s = line.strip()
        if not s.startswith("|"):
            continue
        m = _MD_TABLE_ROW_RE.match(s)
        if not m:
            continue
        col1, col2, col3 = m.group(1).strip(), m.group(2).strip(), m.group(3).strip()
        if col1.lower() == "step" or set(col1.replace("-", "").replace(":", "").strip()) == set():
            continue
        if set(col2.replace("-", "").replace(":", "").strip()) == set():
            continue
        exit_val: int | None = None
        if col3.lstrip("-").isdigit():
            exit_val = int(col3)
        steps.append({"step": col1, "status": col2, "exit_code": exit_val})
    return steps


async def execute_platform_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    store: Any = None,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
    simulate: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    ntype = node["type"]
    cfg = node.get("config") or {}
    first = items[0] if items and isinstance(items[0], dict) else {}

    def _res(val: Any, item: dict[str, Any], idx: int = 0, field_name: str = "") -> Any:
        return resolve_value(
            val, item, node_outputs, secrets_map, items=items, run_index=idx, workflow=workflow, execution_id=execution_id, field_name=field_name
        )

    if ntype == "pipeline_run":
        raw_pfile = str(_res(cfg.get("pipeline_file") or "pipeline.toml", first, 0, "pipeline_file")).strip()
        pfile = Path(raw_pfile)
        if not pfile.exists():
            ws_p = WORKSPACE_DIR / pfile.name
            if ws_p.exists():
                pfile = ws_p
        if not pfile.exists():
            return {"error": [{**first, "error": f"Pipeline file not found: {raw_pfile}"}]}

        wdir_raw = str(_res(cfg.get("working_dir") or "", first, 0, "working_dir")).strip()
        cwd_path = Path(wdir_raw).resolve() if wdir_raw else pfile.resolve().parent
        timeout_s = min(max(float(cfg.get("timeout_s") or 300.0), 1.0), 600.0)

        with tempfile.TemporaryDirectory(prefix="ff_pipe_") as tmp:
            summary_path = Path(tmp) / "summary.md"
            pipe_bin = _resolve_cli_binary("pipeline")
            argv = [pipe_bin, "run", str(pfile.resolve()), "--out", str(summary_path)]
            proc = await asyncio.create_subprocess_exec(
                *argv,
                cwd=str(cwd_path),
                env=_build_restricted_env([]),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
            except asyncio.TimeoutError:
                try:
                    proc.kill()
                    await proc.wait()
                except Exception:
                    pass
                return {"error": [{**first, "error": f"pipeline run timed out after {timeout_s:g}s"}]}

            rc = int(proc.returncode or 0)
            stdout = stdout_b.decode("utf-8", errors="replace").strip()
            stderr = stderr_b.decode("utf-8", errors="replace").strip()
            summary_md = summary_path.read_text(encoding="utf-8", errors="replace") if summary_path.exists() else stdout
            steps = parse_pipeline_step_table(summary_md) or parse_pipeline_step_table(stdout)
            attention = [s for s in steps if str(s["status"]).upper() in ("WARN", "BLOCKED", "FAILED", "TIMEOUT")]

            binaries = dict(first.get("binary") or {})
            if summary_md:
                binaries["summary"] = save_binary(
                    execution_id or "adhoc",
                    summary_md.encode("utf-8"),
                    "pipeline_summary.md",
                    "text/markdown",
                )

            out_rec = {
                **first,
                "pipeline_file": str(pfile),
                "exit_code": rc,
                "steps": steps,
                "attention_steps": attention,
                "summary_markdown": summary_md[:8000],
                "stdout": stdout[:4000],
                "stderr": stderr[:2000],
                "binary": binaries,
            }
            if rc == 0 and not attention:
                return {"ok": [out_rec]}
            if rc in (1, 2) or attention:
                return {"review": [out_rec]}
            return {"error": [out_rec]}

    if ntype == "databricks_sql":
        read_only = bool(cfg.get("read_only", True))
        query = str(_res(cfg.get("query") or "", first, 0, "query")).strip()
        if not query:
            raise ValueError("databricks_sql requires a SQL query")
        q_stripped = _strip_sql_string_literals(query)
        if read_only and (not _READONLY_SQL_RE.match(q_stripped) or _FORBIDDEN_SQL_RE.search(q_stripped)):
            raise ValueError("databricks_sql is in read-only mode: only SELECT / WITH queries are permitted.")

        raw_params = cfg.get("params") or "[]"
        params_parsed = json.loads(raw_params) if isinstance(raw_params, str) and raw_params.strip() else (raw_params or [])
        params = _res(params_parsed, first, 0, "params")

        hostname = str(_res(cfg.get("server_hostname") or "", first, 0, "server_hostname")).strip()
        http_path = str(_res(cfg.get("http_path") or "", first, 0, "http_path")).strip()
        token = str(_res(cfg.get("access_token") or "", first, 0, "access_token")).strip()
        cred_name = str(cfg.get("credential") or "").strip()
        if cred_name and store is not None:
            cred = store.get_credential(cred_name)
            if cred and isinstance(cred.get("data"), dict):
                token = str(cred["data"].get("token") or cred["data"].get("access_token") or token)
                hostname = str(cred["data"].get("server_hostname") or hostname)
                http_path = str(cred["data"].get("http_path") or http_path)

        if simulate:
            return {
                "main": [
                    {
                        **first,
                        "simulated": True,
                        "would_do": "Databricks SQL",
                        "server_hostname": hostname or "mock-databricks",
                        "http_path": http_path,
                        "read_only": read_only,
                        "query": query,
                    }
                ]
            }

        mock_db = str(_res(cfg.get("mock_sqlite_db") or "", first, 0, "mock_sqlite_db")).strip()
        if mock_db:
            WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
            db_path = WORKSPACE_DIR / Path(mock_db).name
            conn = sqlite3.connect(db_path)
            conn.row_factory = sqlite3.Row
            try:
                cur = conn.execute(query, list(params) if isinstance(params, list) else [])
                rows = [dict(r) for r in cur.fetchall()]
            finally:
                conn.close()
            return {"main": [{**r, "_source": "databricks_sql_mock"} for r in rows]}

        if not hostname or not http_path or not token:
            raise ValueError("databricks_sql requires server_hostname, http_path, and access_token (or a vault credential)")

        try:
            from databricks import sql as dbsql  # type: ignore
        except ImportError as exc:
            raise ImportError(
                "databricks-sql-connector is optional and not installed. "
                "Install it with: pip install databricks-sql-connector"
            ) from exc

        def _exec_sync() -> list[dict[str, Any]]:
            kwargs: dict[str, Any] = {
                "server_hostname": hostname,
                "http_path": http_path,
                "access_token": token,
            }
            if cfg.get("catalog"):
                kwargs["catalog"] = str(cfg["catalog"]).strip()
            if cfg.get("schema"):
                kwargs["schema"] = str(cfg["schema"]).strip()
            with dbsql.connect(**kwargs) as conn:
                with conn.cursor() as cur:
                    cur.execute(query, params if params else None)
                    cols = [d[0] for d in (cur.description or [])]
                    return [dict(zip(cols, row)) for row in cur.fetchall()]

        rows = await asyncio.to_thread(_exec_sync)
        return {"main": rows}

    raise ValueError(f"Unknown platform node type: {ntype}")
