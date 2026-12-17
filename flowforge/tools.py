"""Allowlisted local CLI tool runner with 0=ok / 1=warn / 2=blocked exit-code routing (T1)."""

from __future__ import annotations

import asyncio
import csv
import json
import sys
import tempfile
import tomllib
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_TOOLS_TOML = ROOT_DIR / "tools.toml"


def load_tools_allowlist(toml_path: Path | None = None) -> dict[str, dict[str, Any]]:
    """Read allowlisted CLI tools from tools.toml. Only declared tools can be executed."""
    path = Path(toml_path) if toml_path is not None else DEFAULT_TOOLS_TOML
    if not path.exists():
        return {}
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    tools = raw.get("tools") or {}
    out: dict[str, dict[str, Any]] = {}
    for name, spec in tools.items():
        if not isinstance(spec, dict) or not isinstance(spec.get("command"), list) or not spec["command"]:
            continue
        out[str(name)] = {
            "name": str(name),
            "description": str(spec.get("description") or ""),
            "command": [str(arg) for arg in spec["command"]],
            "cwd": str(spec.get("cwd") or "."),
            "timeout_s": float(spec.get("timeout_s") or 30.0),
            "output_format": str(spec.get("output_format") or "json"),
            "side_effects": bool(spec.get("side_effects", False)),
        }
    return out


def _render_arg(template: str, subs: dict[str, str], item: dict[str, Any]) -> str:
    out = template
    for k, v in subs.items():
        out = out.replace(k, v)
    # Optional {item.<field>} single-argument substitution (never shell-expanded)
    if "{item." in out:
        import re

        def _repl(m: re.Match[str]) -> str:
            key = m.group(1)
            val = item.get(key, "")
            return "" if val is None else str(val)

        out = re.sub(r"\{item\.([A-Za-z0-9_]+)\}", _repl, out)
    return out


async def execute_allowlisted_tool(
    tool_name: str,
    items: list[dict[str, Any]],
    *,
    toml_path: Path | None = None,
    timeout_override: float | None = None,
) -> tuple[str, dict[str, Any]]:
    """Execute an allowlisted CLI tool via subprocess_exec (no shell!) and map exit code to port.

    Exit-code contract:
      0 -> "ok"
      1 -> "warn"
      2 -> "blocked"
      anything else / timeout -> "error"
    """
    catalog = load_tools_allowlist(toml_path)
    if tool_name not in catalog:
        raise ValueError(
            f"Tool '{tool_name}' is not in the tools.toml allowlist. Available tools: {sorted(catalog.keys())}"
        )
    spec = catalog[tool_name]
    timeout_s = min(max(float(timeout_override or spec["timeout_s"]), 0.5), 300.0)
    base_dir = (Path(toml_path).resolve().parent if toml_path is not None else ROOT_DIR)
    cwd_path = (base_dir / spec["cwd"]).resolve()

    with tempfile.TemporaryDirectory(prefix="ff_tool_") as tmp:
        tmp_dir = Path(tmp)
        in_json = tmp_dir / "input.json"
        in_csv = tmp_dir / "input.csv"
        out_json = tmp_dir / "output.json"
        out_csv = tmp_dir / "output.csv"
        out_md = tmp_dir / "output.md"

        in_json.write_text(json.dumps(items, indent=2, default=str), encoding="utf-8")
        if items:
            keys = list(dict.fromkeys(k for it in items if isinstance(it, dict) for k in it.keys()))
            if keys:
                with in_csv.open("w", encoding="utf-8", newline="") as f:
                    w = csv.DictWriter(f, fieldnames=keys)
                    w.writeheader()
                    for it in items:
                        w.writerow({k: it.get(k, "") for k in keys})

        subs = {
            "{python}": sys.executable,
            "{input_json}": str(in_json),
            "{input_csv}": str(in_csv),
            "{output_json}": str(out_json),
            "{output_csv}": str(out_csv),
            "{output_md}": str(out_md),
        }
        first_item = items[0] if items and isinstance(items[0], dict) else {}
        argv = [_render_arg(part, subs, first_item) for part in spec["command"]]

        proc = await asyncio.create_subprocess_exec(
            *argv,
            cwd=str(cwd_path),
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
        if out_json.exists():
            try:
                parsed_output = json.loads(out_json.read_text(encoding="utf-8"))
            except ValueError:
                parsed_output = out_json.read_text(encoding="utf-8")
        elif out_csv.exists():
            with out_csv.open("r", encoding="utf-8", newline="") as f:
                parsed_output = [dict(r) for r in csv.DictReader(f)]
        elif out_md.exists():
            parsed_output = out_md.read_text(encoding="utf-8")
        elif stdout:
            try:
                parsed_output = json.loads(stdout)
            except ValueError:
                parsed_output = None

        port = "ok" if rc == 0 else ("warn" if rc == 1 else ("blocked" if rc == 2 else "error"))
        result_item: dict[str, Any] = {
            "tool": tool_name,
            "exit_code": rc,
            "port": port,
            "stdout": stdout[:4000],
            "stderr": stderr[:2000],
            "data": parsed_output,
        }
        if isinstance(parsed_output, dict):
            result_item = {**first_item, **parsed_output, **result_item}
        else:
            result_item = {**first_item, **result_item}
        return port, result_item
