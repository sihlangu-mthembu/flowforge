"""U1: Allowlisted local CLI tool runner with file/folder adapter, env_allow isolation, catalog import & 0/1/2 routing."""

from __future__ import annotations

import asyncio
import csv
import json
import os
import re
import shutil
import sys
import tempfile
import tomllib
from pathlib import Path
from typing import Any

from flowforge.binary import resolve_binary_ref, save_binary

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_TOOLS_TOML = ROOT_DIR / "tools.toml"
PLUGINS_DIR = ROOT_DIR / "plugins"
WORKSPACE_DIR = ROOT_DIR / "data" / "workspace"
TOOLS_DATA_DIR = ROOT_DIR / "data" / "tools_state"

# Minimal safe OS variables required for Python/subprocess launch (never leaks app secrets!)
_BASE_ENV_KEYS = {"PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "TEMP", "TMP", "PATHEXT", "HOME", "USERPROFILE", "LANG", "LC_ALL"}


def _resolve_cli_binary(bin_name: str) -> str:
    """Resolve a CLI executable installed alongside sys.executable (venv Scripts/bin) or on PATH."""
    py_dir = Path(sys.executable).resolve().parent
    candidates = [py_dir / bin_name, py_dir / f"{bin_name}.exe", py_dir / f"{bin_name}.cmd"]
    for c in candidates:
        if c.exists():
            return str(c)
    found = shutil.which(bin_name)
    return found or bin_name


def load_tools_allowlist(toml_path: Path | None = None) -> dict[str, dict[str, Any]]:
    """Read allowlisted CLI tools from tools.toml. Only declared tools can be executed."""
    path = Path(toml_path) if toml_path is not None else DEFAULT_TOOLS_TOML
    if not path.exists():
        return {}
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    tools = raw.get("tools") or {}
    out: dict[str, dict[str, Any]] = {}
    for name, spec in tools.items():
        if not isinstance(spec, dict):
            continue
        cmd = spec.get("command") or spec.get("args")
        if not isinstance(cmd, list) or not cmd:
            continue
        ok_codes = [int(c) for c in (spec.get("ok") if spec.get("ok") is not None else [0])]
        warn_codes = [int(c) for c in (spec.get("warn") if spec.get("warn") is not None else [1])]
        block_codes = [int(c) for c in (spec.get("block") if spec.get("block") is not None else [2])]
        out[str(name)] = {
            "name": str(name),
            "description": str(spec.get("description") or ""),
            "command": [str(arg) for arg in cmd],
            "cwd": str(spec.get("cwd") or "."),
            "timeout_s": float(spec.get("timeout_s") or 60.0),
            "output_format": str(spec.get("output_format") or "json"),
            "side_effects": bool(spec.get("side_effects", False)),
            "inputs": list(spec.get("inputs") or []),
            "outputs": list(spec.get("outputs") or []),
            "env_allow": [str(k) for k in (spec.get("env_allow") or [])],
            "checks": [str(c) for c in (spec.get("checks") or [])],
            "ok": ok_codes,
            "warn": warn_codes,
            "block": block_codes,
            "demo_fixture": bool(spec.get("demo_fixture", False)),
        }
    return out


def _render_arg(template: str, subs: dict[str, str], item: dict[str, Any]) -> str:
    out = template
    if out.startswith("{cli:") and out.endswith("}"):
        return _resolve_cli_binary(out[5:-1].strip())
    for k, v in subs.items():
        out = out.replace(k, v)
    if "{item." in out:
        def _repl(m: re.Match[str]) -> str:
            key = m.group(1)
            val = item.get(key, "")
            return "" if val is None else str(val)

        out = re.sub(r"\{item\.([A-Za-z0-9_]+)\}", _repl, out)
    return out


def _build_restricted_env(env_allow: list[str]) -> dict[str, str]:
    """Inherit ONLY minimal OS runtime vars + explicitly allowlisted env_allow names."""
    allowed = set(_BASE_ENV_KEYS) | {k.strip() for k in env_allow if k.strip()}
    out: dict[str, str] = {}
    for k, v in os.environ.items():
        if k in allowed or k.upper() in allowed:
            out[k] = v
    return out


def _write_csv(path: Path, items: list[dict[str, Any]]) -> None:
    keys = list(dict.fromkeys(k for it in items if isinstance(it, dict) for k in it.keys() if k != "binary"))
    with path.open("w", encoding="utf-8", newline="") as f:
        if keys:
            w = csv.DictWriter(f, fieldnames=keys)
            w.writeheader()
            for it in items:
                if isinstance(it, dict):
                    w.writerow({k: it.get(k, "") for k in keys})
        else:
            f.write("")


def _parse_output_file(path: Path, fmt: str) -> Any:
    """Parse a declared output file; raises ValueError on corrupt/unparseable content.

    Supported parsers: json, csv, md, text, file, xlsx, none.
    """
    f = (fmt or "none").strip().lower()
    if f in ("none", "file"):
        return {"file_name": path.name, "size": path.stat().st_size, "path": str(path)}
    if f == "json":
        text = path.read_text(encoding="utf-8")
        return json.loads(text)
    if f == "csv":
        text = path.read_text(encoding="utf-8-sig")
        if not text.strip():
            raise ValueError(f"Empty CSV output file: {path.name}")
        return [dict(r) for r in csv.DictReader(text.splitlines())]
    if f in ("md", "text"):
        return path.read_text(encoding="utf-8", errors="replace")
    if f == "xlsx":
        import openpyxl

        wb = openpyxl.load_workbook(path, data_only=True)
        try:
            ws = wb.active
            rows = list(ws.iter_rows(values_only=True))
        finally:
            wb.close()
        if not rows:
            return []
        headers = [str(h if h is not None else f"col_{i}") for i, h in enumerate(rows[0])]
        return [{headers[i]: (r[i] if i < len(r) else None) for i in range(len(headers))} for r in rows[1:]]
    return path.read_text(encoding="utf-8", errors="replace")


def _map_exit_code_to_port(rc: int, spec: dict[str, Any]) -> str:
    """Map subprocess exit code using per-tool ok / warn / block lists in tools.toml."""
    if rc in (spec.get("ok") or [0]):
        return "ok"
    if rc in (spec.get("warn") or [1]):
        return "warn"
    if rc in (spec.get("block") or [2]):
        return "blocked"
    return "error"


async def execute_allowlisted_tool(
    tool_name: str,
    items: list[dict[str, Any]],
    *,
    toml_path: Path | None = None,
    timeout_override: float | None = None,
    execution_id: str = "",
) -> tuple[str, dict[str, Any]]:
    """Execute an allowlisted CLI tool via subprocess_exec (no shell!) and map exit code to port.

    Supports both simple JSON/CSV scripts and U1 file-adapter mode (`inputs`, `outputs`, `env_allow`, `{run_dir}`).
    Exit-code contract: 0 -> ok, 1 -> warn, 2 -> blocked, other/timeout/missing-output -> error.
    """
    catalog = load_tools_allowlist(toml_path)
    if tool_name not in catalog:
        raise ValueError(
            f"Tool '{tool_name}' is not in the tools.toml allowlist. Available tools: {sorted(catalog.keys())}"
        )
    spec = catalog[tool_name]
    timeout_s = min(max(float(timeout_override or spec["timeout_s"]), 0.5), 300.0)
    base_dir = Path(toml_path).resolve().parent if toml_path is not None else ROOT_DIR
    cwd_path = (base_dir / spec["cwd"]).resolve()
    first_item = items[0] if items and isinstance(items[0], dict) else {}

    with tempfile.TemporaryDirectory(prefix="ff_tool_") as tmp:
        run_dir = Path(tmp)
        in_json = run_dir / "input.json"
        in_csv = run_dir / "input.csv"
        out_json = run_dir / "output.json"
        out_csv = run_dir / "output.csv"
        out_md = run_dir / "output.md"

        in_json.write_text(json.dumps(items, indent=2, default=str), encoding="utf-8")
        if items:
            _write_csv(in_csv, items)

        from datetime import datetime, timezone

        TOOLS_DATA_DIR.mkdir(parents=True, exist_ok=True)
        WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
        today_str = str(first_item.get("today") or datetime.now(timezone.utc).strftime("%Y-%m-%d"))

        subs: dict[str, str] = {
            "{python}": sys.executable,
            "{run_dir}": str(run_dir),
            "{data}": str(TOOLS_DATA_DIR),
            "{workspace}": str(WORKSPACE_DIR),
            "{today}": today_str,
            "{input_json}": str(in_json),
            "{input_csv}": str(in_csv),
            "{output_json}": str(out_json),
            "{output_csv}": str(out_csv),
            "{output_md}": str(out_md),
        }

        # U1 + Real Tools: Materialize declared inputs into run_dir (items:json, items:csv, binary:<prop>, config:<name>, path)
        for inp in spec.get("inputs") or []:
            if not isinstance(inp, dict) or not inp.get("name"):
                continue
            iname = str(inp["name"])
            src_kind = str(inp.get("from") or "items:json")
            if src_kind == "items:json":
                p = run_dir / f"in_{iname}.json"
                p.write_text(json.dumps(items, indent=2, default=str), encoding="utf-8")
                subs[f"{{in.{iname}}}"] = str(p)
            elif src_kind == "items:csv":
                p = run_dir / f"in_{iname}.csv"
                _write_csv(p, items)
                subs[f"{{in.{iname}}}"] = str(p)
            elif src_kind.startswith("binary:"):
                bprop = src_kind.split(":", 1)[1].strip() or "data"
                bmeta = (first_item.get("binary") or {}).get(bprop)
                if bmeta and bmeta.get("ref"):
                    bsrc = resolve_binary_ref(bmeta["ref"])
                    dest = run_dir / (bmeta.get("file_name") or f"in_{iname}.bin")
                    shutil.copyfile(bsrc, dest)
                    subs[f"{{in.{iname}}}"] = str(dest)
                else:
                    dest = run_dir / f"in_{iname}_missing"
                    subs[f"{{in.{iname}}}"] = str(dest)
            elif src_kind.startswith("config:"):
                cfg_name = src_kind.split(":", 1)[1].strip()
                override = str(first_item.get(iname) or "").strip()
                if override and Path(override).exists():
                    subs[f"{{in.{iname}}}"] = str(Path(override).resolve())
                else:
                    ws_candidate = (WORKSPACE_DIR / cfg_name).resolve()
                    if WORKSPACE_DIR.resolve() not in ws_candidate.parents and ws_candidate != WORKSPACE_DIR.resolve():
                        raise ValueError(f"Config input '{cfg_name}' escapes workspace directory")
                    subs[f"{{in.{iname}}}"] = str(ws_candidate)
            elif src_kind == "path":
                raw_path = str(first_item.get(iname) or first_item.get("path") or "").strip()
                subs[f"{{in.{iname}}}"] = raw_path or str(run_dir / f"in_{iname}_missing")

        # U1 + Real Tools: Map declared output file paths inside run_dir (supports optional outputs)
        declared_outputs: list[tuple[str, Path, str, bool]] = []
        for out_spec in spec.get("outputs") or []:
            if not isinstance(out_spec, dict) or not out_spec.get("name"):
                continue
            oname = str(out_spec["name"])
            rel_path = str(out_spec.get("path") or f"out_{oname}.json").lstrip("/\\")
            parse_fmt = str(out_spec.get("parse") or "json")
            is_optional = bool(out_spec.get("optional", False))
            opath = (run_dir / rel_path).resolve()
            if run_dir.resolve() not in opath.parents and opath != run_dir.resolve():
                raise ValueError(f"Declared tool output '{rel_path}' escapes run_dir")
            opath.parent.mkdir(parents=True, exist_ok=True)
            subs[f"{{out.{oname}}}"] = str(opath)
            declared_outputs.append((oname, opath, parse_fmt, is_optional))

        argv = [_render_arg(part, subs, first_item) for part in spec["command"]]
        child_env = _build_restricted_env(spec.get("env_allow") or [])

        proc = await asyncio.create_subprocess_exec(
            *argv,
            cwd=str(cwd_path),
            env=child_env,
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
            return (
                "error",
                {
                    "tool": tool_name,
                    "exit_code": -1,
                    "status": "timeout",
                    "error": f"Tool '{tool_name}' timed out after {timeout_s:g}s",
                    "stdout": "",
                    "stderr": "",
                    "data": None,
                },
            )

        rc = int(proc.returncode or 0)
        stdout = stdout_b.decode("utf-8", errors="replace").strip()
        stderr = stderr_b.decode("utf-8", errors="replace").strip()

        parsed_output: Any = None
        outputs_map: dict[str, Any] = {}
        binaries_out: dict[str, Any] = dict(first_item.get("binary") or {})
        output_errors: list[str] = []

        if declared_outputs:
            for oname, opath, parse_fmt, is_optional in declared_outputs:
                if not opath.exists():
                    if not is_optional:
                        output_errors.append(f"Expected output '{oname}' ({opath.name}) was not created")
                    continue
                try:
                    parsed = _parse_output_file(opath, parse_fmt)
                    outputs_map[oname] = parsed
                    if parsed_output is None:
                        parsed_output = parsed
                    if execution_id or parse_fmt.strip().lower() == "file":
                        binaries_out[oname] = save_binary(execution_id or "adhoc", opath.read_bytes(), opath.name)
                except Exception as exc:
                    output_errors.append(f"Failed to parse output '{oname}' ({parse_fmt}): {exc}")
        else:
            if out_json.exists():
                try:
                    parsed_output = json.loads(out_json.read_text(encoding="utf-8"))
                except ValueError as exc:
                    output_errors.append(f"Unparseable output.json: {exc}")
            elif out_csv.exists():
                try:
                    with out_csv.open("r", encoding="utf-8", newline="") as f:
                        parsed_output = [dict(r) for r in csv.DictReader(f)]
                except Exception as exc:
                    output_errors.append(f"Unparseable output.csv: {exc}")
            elif out_md.exists():
                parsed_output = out_md.read_text(encoding="utf-8")
            elif stdout:
                try:
                    parsed_output = json.loads(stdout)
                except ValueError:
                    parsed_output = stdout if spec.get("output_format") == "text" else None

        # Fail safe: missing or unparseable required output routes to error, NEVER ok!
        if output_errors:
            port = "error"
        else:
            port = _map_exit_code_to_port(rc, spec)

        result_item: dict[str, Any] = {
            "tool": tool_name,
            "exit_code": rc,
            "port": port,
            "stdout": stdout[:4000],
            "stderr": stderr[:2000],
            "data": parsed_output,
        }
        if outputs_map:
            result_item["tool_outputs"] = outputs_map
        if binaries_out:
            result_item["binary"] = binaries_out
        if output_errors:
            result_item["error"] = "; ".join(output_errors)

        if isinstance(parsed_output, dict):
            result_item = {**first_item, **parsed_output, **result_item}
        else:
            result_item = {**first_item, **result_item}
        return port, result_item


def _parse_catalog_file(catalog_path: Path) -> list[dict[str, Any]]:
    """Parse a workbench catalog YAML (via PyYAML if installed or simple parser) or JSON file."""
    raw_text = catalog_path.read_text(encoding="utf-8")
    if catalog_path.suffix.lower() == ".json":
        doc = json.loads(raw_text)
    else:
        try:
            import yaml  # type: ignore

            doc = yaml.safe_load(raw_text)
        except ImportError:
            # Lightweight fallback parser for simple YAML lists of dicts when PyYAML isn't installed
            doc = _parse_simple_catalog_yaml(raw_text)
    if isinstance(doc, list):
        return [t for t in doc if isinstance(t, dict)]
    if isinstance(doc, dict):
        tools = doc.get("tools") or []
        if isinstance(tools, dict):
            return [{"id": k, **v} for k, v in tools.items() if isinstance(v, dict)]
        return [t for t in tools if isinstance(t, dict)]
    return []


def _parse_simple_catalog_yaml(text: str) -> dict[str, Any]:
    """Minimal zero-dependency parser for workbench tools.yaml catalogs."""
    tools: list[dict[str, Any]] = []
    cur: dict[str, Any] | None = None
    in_checks = False
    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].rstrip()
        if not line.strip():
            continue
        stripped = line.strip()
        if stripped == "tools:":
            continue
        if re.match(r"^\s*-\s+id:\s*", raw_line):
            if cur:
                tools.append(cur)
            cur = {"id": stripped.split(":", 1)[1].strip().strip("\"'"), "checks": []}
            in_checks = False
            continue
        if cur is None:
            continue
        if stripped == "checks:":
            in_checks = True
            continue
        if in_checks and stripped.startswith("- "):
            cur.setdefault("checks", []).append(stripped[2:].strip().strip("\"'"))
            continue
        if ":" in stripped:
            in_checks = False
            k, v = stripped.split(":", 1)
            v = v.strip().strip("\"'")
            cur[k.strip()] = v
    if cur:
        tools.append(cur)
    return {"tools": tools}


def import_workbench_catalog(
    catalog_path: Path,
    *,
    plugins_dir: Path | None = None,
) -> dict[str, Any]:
    """U1: Turn each tool in workbench/catalog/tools.yaml into a ready-configured FlowForge palette plugin node."""
    cat_path = Path(catalog_path)
    if not cat_path.exists():
        raise FileNotFoundError(f"Catalog file not found: {cat_path}")
    entries = _parse_catalog_file(cat_path)
    if not entries:
        raise ValueError(f"No tools found in catalog: {cat_path}")

    pdir = Path(plugins_dir) if plugins_dir is not None else PLUGINS_DIR
    pdir.mkdir(parents=True, exist_ok=True)
    generated: list[str] = []

    for entry in entries:
        raw_id = str(entry.get("id") or entry.get("name") or "").strip()
        slug = re.sub(r"[^a-z0-9_]+", "_", raw_id.lower()).strip("_")
        if not slug:
            continue
        node_type = f"wb_{slug}"
        label = str(entry.get("name") or raw_id)
        desc = str(entry.get("description") or f"Workbench CLI tool: {raw_id}")
        checks = entry.get("checks") or []
        if isinstance(checks, list) and checks:
            desc = f"{desc} Checks: {', '.join(str(c) for c in checks[:6])}."

        mod_path = pdir / f"workbench_{slug}.py"
        code = f'''"""Auto-generated FlowForge Workbench Catalog node for `{raw_id}` (U1)."""

from __future__ import annotations

from typing import Any

from flowforge.tools import execute_allowlisted_tool

NODE_SPEC: dict[str, Any] = {{
    "type": {node_type!r},
    "label": {label!r},
    "category": "Plugins",
    "color": "#f59e0b",
    "icon": "🛠",
    "inputs": ["main"],
    "outputs": ["ok", "warn", "blocked", "error"],
    "description": {desc!r},
    "fields": [
        {{"name": "tool_name", "label": "Allowlisted tool key (tools.toml)", "kind": "text", "default": {slug!r}}},
        {{"name": "timeout_s", "label": "Timeout (seconds)", "kind": "number", "default": 30}},
    ],
}}


async def execute(node: dict[str, Any], items: list[dict[str, Any]], ctx: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    cfg = node.get("config") or {{}}
    tname = str(cfg.get("tool_name") or {slug!r}).strip()
    t_ovr = cfg.get("timeout_s")
    port, res_item = await execute_allowlisted_tool(
        tname,
        items,
        timeout_override=float(t_ovr) if t_ovr else None,
        execution_id=str(ctx.get("execution_id") or ""),
    )
    return {{port: [res_item]}}
'''
        mod_path.write_text(code, encoding="utf-8")
        generated.append(node_type)

    return {"imported": len(generated), "node_types": generated, "plugins_dir": str(pdir)}
