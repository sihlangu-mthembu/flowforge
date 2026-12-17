"""Example FlowForge plugin: CSV Parser & Builder."""

from __future__ import annotations

import csv
import io
from typing import Any

from flowforge.expressions import resolve_value

NODE_SPEC: dict[str, Any] = {
    "type": "plugin_csv",
    "label": "CSV Parse / Build",
    "category": "Plugins",
    "color": "#2dd4bf",
    "icon": "▤",
    "inputs": ["main"],
    "outputs": ["main", "error"],
    "description": "Plugin: parse a CSV string into JSON items, or convert items into CSV text.",
    "fields": [
        {"name": "mode", "label": "Mode", "kind": "select", "options": ["parse", "build"], "default": "parse"},
        {"name": "csv_field", "label": "CSV text or expression (for parse)", "kind": "textarea", "default": "{{ $json.csv }}"},
    ],
}


async def execute(node: dict[str, Any], items: list[dict[str, Any]], ctx: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    cfg = node.get("config") or {}
    mode = str(cfg.get("mode", "parse"))
    if mode == "parse":
        out: list[dict[str, Any]] = []
        for item in items:
            raw = str(resolve_value(cfg.get("csv_field", "{{ $json.csv }}"), item, ctx["node_outputs"], ctx["secrets"]))
            reader = csv.DictReader(io.StringIO(raw.strip()))
            for row in reader:
                out.append(dict(row))
        return {"main": out}

    if not items:
        return {"main": [{"csv": ""}]}
    keys = list(dict.fromkeys(k for it in items for k in it.keys()))
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=keys)
    writer.writeheader()
    for it in items:
        writer.writerow({k: it.get(k, "") for k in keys})
    return {"main": [{"csv": buf.getvalue(), "rows": len(items)}]}
