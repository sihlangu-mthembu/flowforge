"""B1: Generate ready-to-use FlowForge plugin nodes automatically from any OpenAPI 3.x spec."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import httpx

PLUGINS_DIR = Path(__file__).resolve().parent.parent / "plugins"


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(s or "").lower()).strip("_") or "op"


def _map_security_kind(spec: dict[str, Any]) -> str:
    schemes = ((spec.get("components") or {}).get("securitySchemes") or {})
    for s in schemes.values():
        if not isinstance(s, dict):
            continue
        stype = str(s.get("type") or "").lower()
        if stype == "http":
            return "basic" if str(s.get("scheme") or "").lower() == "basic" else "bearer"
        if stype == "apikey":
            return "api_key_header"
        if stype == "oauth2":
            return "oauth2"
    return ""


def generate_openapi_nodes(
    spec: dict[str, Any],
    *,
    prefix: str = "",
    write_plugin_file: bool = False,
    plugins_dir: Path | None = None,
) -> dict[str, Any]:
    """Parse an OpenAPI 3.x dict and build FlowForge NODE_SPEC + async executors per operation.

    If `write_plugin_file=True`, writes a reusable drop-in plugin module into `plugins/`.
    """
    info = spec.get("info") or {}
    api_title = str(info.get("title") or prefix or "OpenAPI")
    slug_prefix = _slug(prefix or api_title)[:20]
    servers = spec.get("servers") or []
    base_url = str((servers[0].get("url") if servers and isinstance(servers[0], dict) else "") or "").rstrip("/")
    auth_hint = _map_security_kind(spec)

    operations: list[dict[str, Any]] = []
    for path_str, path_item in (spec.get("paths") or {}).items():
        if not isinstance(path_item, dict):
            continue
        path_params = path_item.get("parameters") or []
        for method in ("get", "post", "put", "patch", "delete"):
            op = path_item.get(method)
            if not isinstance(op, dict):
                continue
            op_id = str(op.get("operationId") or f"{method}_{_slug(path_str)}")
            node_type = f"openapi_{slug_prefix}_{_slug(op_id)}"
            summary = str(op.get("summary") or op.get("description") or f"{method.upper()} {path_str}")
            all_params = list(path_params) + list(op.get("parameters") or [])

            fields: list[dict[str, Any]] = [
                {"name": "base_url", "label": "Base URL", "kind": "text", "default": base_url},
                {"name": "credential", "label": f"Credential ({auth_hint or 'optional'})", "kind": "text", "default": ""},
            ]
            param_meta: list[dict[str, str]] = []
            for p in all_params:
                if not isinstance(p, dict) or not p.get("name"):
                    continue
                pname = str(p["name"])
                pin = str(p.get("in") or "query")
                if pin in ("path", "query", "header"):
                    param_meta.append({"name": pname, "in": pin})
                    fields.append({
                        "name": f"param_{pname}",
                        "label": f"{pname} ({pin}{'*' if p.get('required') else ''})",
                        "kind": "text",
                        "default": "",
                    })
            if method in ("post", "put", "patch"):
                fields.append({"name": "body", "label": "JSON Request Body", "kind": "json", "default": "{}"})

            node_spec = {
                "type": node_type,
                "label": f"{api_title}: {op_id}",
                "category": "Plugins",
                "color": "#38bdf8",
                "icon": "◈",
                "inputs": ["main"],
                "outputs": ["main", "error"],
                "description": f"OpenAPI {method.upper()} {path_str} — {summary[:90]}",
                "fields": fields,
            }
            operations.append({
                "node_spec": node_spec,
                "method": method.upper(),
                "path": path_str,
                "params": param_meta,
                "base_url": base_url,
            })

    written_path: str | None = None
    if write_plugin_file and operations:
        pdir = Path(plugins_dir) if plugins_dir is not None else PLUGINS_DIR
        pdir.mkdir(parents=True, exist_ok=True)
        # Emit one plugin file per operation so the existing plugins/*.py loader auto-discovers all of them!
        saved_files: list[str] = []
        for op in operations:
            fname = pdir / f"{op['node_spec']['type']}.py"
            code = _render_plugin_module(op)
            fname.write_text(code, encoding="utf-8", newline="\n")
            saved_files.append(str(fname))
        written_path = saved_files[0] if len(saved_files) == 1 else str(pdir)

    return {
        "title": api_title,
        "base_url": base_url,
        "auth_hint": auth_hint,
        "count": len(operations),
        "nodes": [op["node_spec"] for op in operations],
        "operations": operations,
        "written_path": written_path,
    }


def _render_plugin_module(op: dict[str, Any]) -> str:
    spec_json = json.dumps(op["node_spec"], indent=2)
    meta_json = json.dumps({"method": op["method"], "path": op["path"], "params": op["params"], "base_url": op["base_url"]}, indent=2)
    return f'''"""Auto-generated FlowForge OpenAPI plugin node: {op['node_spec']['type']}."""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import quote

import httpx

from flowforge.expressions import resolve_value

NODE_SPEC: dict[str, Any] = json.loads({json.dumps(spec_json)})
_OP_META: dict[str, Any] = json.loads({json.dumps(meta_json)})


async def execute(node: dict[str, Any], items: list[dict[str, Any]], ctx: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    cfg = node.get("config") or {{}}
    base = str(cfg.get("base_url") or _OP_META["base_url"]).rstrip("/")
    cred_ref = str(cfg.get("credential") or "").strip()
    out = []
    async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
        for item in items:
            path = _OP_META["path"]
            query: dict[str, str] = {{}}
            headers: dict[str, str] = {{}}
            for pm in _OP_META["params"]:
                raw_v = cfg.get(f"param_{{pm['name']}}", "")
                val = resolve_value(raw_v, item, ctx["node_outputs"], ctx["secrets"])
                if val is None or val == "":
                    continue
                if pm["in"] == "path":
                    path = path.replace("{{" + pm["name"] + "}}", quote(str(val), safe=""))
                elif pm["in"] == "query":
                    query[pm["name"]] = str(val)
                elif pm["in"] == "header":
                    headers[pm["name"]] = str(val)
            if cred_ref and ctx.get("store") is not None:
                from flowforge.nodes import _apply_credential_headers
                headers = await _apply_credential_headers(cred_ref, headers, ctx["store"])
            url = f"{{base}}{{path}}"
            json_body = None
            if _OP_META["method"] in ("POST", "PUT", "PATCH"):
                raw_b = cfg.get("body", "")
                if isinstance(raw_b, str) and raw_b.strip():
                    json_body = resolve_value(json.loads(raw_b), item, ctx["node_outputs"], ctx["secrets"])
                elif isinstance(raw_b, (dict, list)):
                    json_body = resolve_value(raw_b, item, ctx["node_outputs"], ctx["secrets"])
            resp = await client.request(_OP_META["method"], url, params=query, headers=headers, json=json_body)
            resp.raise_for_status()
            try:
                data = resp.json()
            except ValueError:
                data = resp.text[:4000]
            out.append({{"status_code": resp.status_code, "url": str(resp.url), "data": data}})
    return {{"main": out}}
'''


async def load_openapi_spec(url_or_dict: str | dict[str, Any]) -> dict[str, Any]:
    if isinstance(url_or_dict, dict):
        return url_or_dict
    s = str(url_or_dict).strip()
    if s.startswith(("http://", "https://")):
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
            r = await client.get(s)
            r.raise_for_status()
            return r.json()
    p = Path(s)
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    return json.loads(s)
