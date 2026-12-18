"""Node specs as JSON Schema (GET /api/nodes/{type}/schema) + auto-generated HTML docs page."""

from __future__ import annotations

import html
import json
from typing import Any

import flowforge.nodes as ff_nodes

_PORT_EXAMPLES: dict[str, tuple[str, dict[str, Any]]] = {
    "main": ("Primary output items.", {"id": "item_1", "status": "ok"}),
    "error": ("Captured node failure routed to fallback.", {"error": "RuntimeError: upstream failed", "node": "Node Name", "node_id": "n2", "input": {}}),
    "true": ("Items matching the condition.", {"amount": 2500, "matched": True}),
    "false": ("Items not matching the condition.", {"amount": 250, "matched": False}),
    "route_0": ("Items matching case_0.", {"status": "urgent"}),
    "route_1": ("Items matching case_1.", {"status": "normal"}),
    "fallback": ("Items not matching any explicit case.", {"status": "other"}),
    "approved": ("Items approved by a human reviewer.", {"approval_decision": "approved", "approver": "Reviewer", "approval_comment": "Verified"}),
    "rejected": ("Items rejected by a human reviewer.", {"approval_decision": "rejected", "approver": "Reviewer", "approval_comment": "Needs revision"}),
    "auto": ("Items passing all deterministic code checks (quotes, arithmetic, or citations).", {"verified": True, "fields": {"total": 1150.0}}),
    "review": ("Items failing one or more code checks, with exact reasons for human review.", {"verified": False, "check_reasons": ["Arithmetic mismatch"]}),
    "ok": ("Allowlisted tool exited with code 0 (clean).", {"exit_code": 0, "status": "ok"}),
    "warn": ("Allowlisted tool exited with code 1 (warnings for review).", {"exit_code": 1, "status": "warn"}),
    "blocked": ("Allowlisted tool exited with code 2 (policy/mandate breach).", {"exit_code": 2, "status": "blocked"}),
    "pass": ("Item passed PII & prompt-injection guardrails cleanly.", {"text": "Clean message", "guardrail_status": "pass"}),
    "flag": ("Item contained masked PII or soft policy warning.", {"masked_text": "ID [SA_ID_REDACTED]", "guardrail_status": "flag"}),
    "block": ("Item blocked due to prompt injection or hard blocklist match.", {"guardrail_status": "block", "reasons": ["Prompt injection detected"]}),
    "approval_required": ("Agent requested a side-effect tool that requires human sign-off.", {"agent_pending_tool": "pay_vendor", "agent_pending_arguments": {}}),
    "in_a_only": ("Keys present only in dataset A.", {"id": "TX-3", "amount": 1800}),
    "in_b_only": ("Keys present only in dataset B.", {"id": "TX-4", "amount": 900}),
    "same": ("Records identical in both datasets.", {"id": "TX-1", "amount": 5000}),
    "different": ("Records matching by key but differing in values.", {"key": "TX-2", "a": {"amount": 3200}, "b": {"amount": 3500}}),
}


def _field_to_json_schema(field: dict[str, Any]) -> dict[str, Any]:
    kind = str(field.get("kind") or "text")
    supports_expr = kind != "code"
    prop: dict[str, Any] = {
        "title": field.get("label") or field["name"],
        "description": field.get("label") or "",
        "x-flowforge-kind": kind,
        "x-supports-expressions": supports_expr,
    }
    if "default" in field:
        prop["default"] = field["default"]

    if kind == "number":
        prop["type"] = "number"
    elif kind == "boolean":
        prop["type"] = "boolean"
    elif kind == "select":
        prop["type"] = "string"
        if field.get("options"):
            prop["enum"] = list(field["options"])
    elif kind == "json":
        prop["type"] = ["string", "object", "array"]
    else:
        prop["type"] = "string"
    return prop


def build_node_json_schema(node_type: str) -> dict[str, Any] | None:
    """Return a rich JSON Schema document + output port examples + complete example node for `node_type`."""
    spec = ff_nodes.NODE_BY_TYPE.get(node_type)
    if not spec:
        return None

    fields = spec.get("fields") or []
    properties: dict[str, Any] = {}
    required: list[str] = []
    expression_fields: list[str] = []
    example_cfg: dict[str, Any] = {}

    for f in fields:
        fname = f["name"]
        properties[fname] = _field_to_json_schema(f)
        if f.get("required"):
            required.append(fname)
        if properties[fname]["x-supports-expressions"]:
            expression_fields.append(fname)
        example_cfg[fname] = f.get("default")

    outputs = list(spec.get("outputs") or ["main"])
    output_ports: dict[str, dict[str, Any]] = {}
    for port in outputs:
        desc, ex_item = _PORT_EXAMPLES.get(port, (f"Output port '{port}'.", {"port": port}))
        output_ports[port] = {"description": desc, "example_item": ex_item}

    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": f"flowforge://nodes/{node_type}",
        "type": node_type,
        "label": spec.get("label", node_type),
        "category": spec.get("category", "Actions"),
        "description": spec.get("description", ""),
        "inputs": list(spec.get("inputs") or []),
        "outputs": outputs,
        "expression_fields": expression_fields,
        "config_schema": {
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": False,
        },
        "output_ports": output_ports,
        "example_node": {
            "id": f"n_{node_type[:10]}",
            "type": node_type,
            "name": spec.get("label", node_type),
            "x": 320,
            "y": 180,
            "config": example_cfg,
        },
    }


def render_nodes_docs_html() -> str:
    """Auto-generate an HTML node reference page directly from build_node_json_schema()."""
    cards: list[str] = []
    for spec in ff_nodes.NODE_CATALOG:
        sch = build_node_json_schema(spec["type"])
        if not sch:
            continue
        props_rows = []
        for pname, pdef in sch["config_schema"]["properties"].items():
            ptype = pdef["type"] if isinstance(pdef["type"], str) else " | ".join(pdef["type"])
            enum_txt = f" enum={pdef['enum']}" if "enum" in pdef else ""
            expr_badge = " <code>{{expr}}</code>" if pdef.get("x-supports-expressions") else ""
            props_rows.append(
                f"<tr><td><code>{html.escape(pname)}</code></td>"
                f"<td><code>{html.escape(ptype)}{html.escape(enum_txt)}</code>{expr_badge}</td>"
                f"<td>{html.escape(str(pdef.get('description', '')))}</td></tr>"
            )
        ports_txt = ", ".join(f"<code>{html.escape(p)}</code>" for p in sch["outputs"])
        example_str = html.escape(json.dumps(sch["example_node"], indent=2))
        cards.append(
            f"<section class='card' id='{html.escape(sch['type'])}'>"
            f"<div class='head'><h2>{html.escape(sch['label'])} <code>{html.escape(sch['type'])}</code></h2>"
            f"<span class='cat'>{html.escape(sch['category'])}</span></div>"
            f"<p>{html.escape(sch['description'])}</p>"
            f"<p><strong>Outputs:</strong> {ports_txt} · <a href='/api/nodes/{html.escape(sch['type'])}/schema'>JSON Schema</a></p>"
            f"<table><thead><tr><th>Field</th><th>Type</th><th>Description</th></tr></thead>"
            f"<tbody>{''.join(props_rows) or '<tr><td colspan=3>No config fields</td></tr>'}</tbody></table>"
            f"<details><summary>Example node JSON</summary><pre>{example_str}</pre></details>"
            f"</section>"
        )

    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"/>
<title>FlowForge Node Reference ({len(cards)} nodes)</title>
<style>
  body{{margin:0;background:#090d16;color:#f1f5f9;font-family:Inter,system-ui,sans-serif;padding:28px;max-width:1040px;margin:auto;}}
  h1{{margin:0 0 6px;color:#fbbf24;}} a{{color:#fbbf24;}}
  .card{{background:#0e1525;border:1px solid rgba(148,163,184,.2);border-radius:12px;padding:18px;margin:16px 0;}}
  .head{{display:flex;justify-content:space-between;align-items:center;gap:12px;}}
  h2{{margin:0;font-size:17px;}} .cat{{font-size:11px;padding:3px 9px;border-radius:99px;background:rgba(245,158,11,.15);color:#fbbf24;}}
  table{{width:100%;border-collapse:collapse;font-size:12.5px;margin-top:10px;}}
  th,td{{text-align:left;padding:6px 8px;border-bottom:1px solid rgba(148,163,184,.12);}}
  pre{{background:#070b13;padding:10px;border-radius:8px;overflow:auto;font-size:11.5px;}}
</style></head><body>
<h1>FlowForge Node Schema Reference</h1>
<p>Generated live from <code>GET /api/nodes/{{type}}/schema</code> ({len(cards)} nodes). <a href="/">← Back to Studio</a></p>
{"".join(cards)}
</body></html>"""
