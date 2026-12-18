"""MCP Authoring Tools (behind FLOWFORGE_MCP_TOKEN) for AI-directed workflow construction & review."""

from __future__ import annotations

import json
from typing import Any

import flowforge.nodes as ff_nodes
from flowforge.diffing import diff_workflow_versions
from flowforge.engine import run_workflow
from flowforge.linter import lint_workflow
from flowforge.narrative import build_run_narrative
from flowforge.schemas import build_node_json_schema
from flowforge.validator import is_draft_workflow, validate_workflow

MCP_AUTHORING_TOOL_SPECS: list[dict[str, Any]] = [
    {
        "name": "list_nodes",
        "description": "List available FlowForge node types, categories, descriptions, and output ports.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "category": {"type": "string", "description": "Optional category filter (Triggers, Actions, Logic, Data, Plugins)"},
            },
        },
    },
    {
        "name": "get_node_schema",
        "description": "Return the full JSON Schema, defaults, expression-capable fields, output port examples, and a complete example node for a node type.",
        "inputSchema": {
            "type": "object",
            "properties": {"node_type": {"type": "string"}},
            "required": ["node_type"],
        },
    },
    {
        "name": "get_workflow",
        "description": "Retrieve a workflow definition by workflow_id.",
        "inputSchema": {
            "type": "object",
            "properties": {"workflow_id": {"type": "string"}},
            "required": ["workflow_id"],
        },
    },
    {
        "name": "create_workflow",
        "description": "Validate and create a new FlowForge workflow (creates v1 + authoring audit entry). Set draft=true to save incomplete work without allowing execution.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "id": {"type": "string"},
                "name": {"type": "string"},
                "description": {"type": "string"},
                "active": {"type": "boolean"},
                "draft": {"type": "boolean"},
                "mcp_exposed": {"type": "boolean"},
                "nodes": {"type": "array"},
                "edges": {"type": "array"},
                "settings": {"type": "object"},
            },
            "required": ["name", "nodes"],
        },
    },
    {
        "name": "update_workflow",
        "description": "Validate and update an existing workflow by workflow_id. Returns structured validation errors if invalid (unless draft=true). Creates a new version + authoring audit entry.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workflow_id": {"type": "string"},
                "name": {"type": "string"},
                "description": {"type": "string"},
                "active": {"type": "boolean"},
                "draft": {"type": "boolean"},
                "mcp_exposed": {"type": "boolean"},
                "nodes": {"type": "array"},
                "edges": {"type": "array"},
                "settings": {"type": "object"},
            },
            "required": ["workflow_id"],
        },
    },
    {
        "name": "validate_workflow",
        "description": "Strictly validate a workflow JSON object (unknown types/fields, types, enums, edges, ports, cycles, expressions) and return {valid, errors}.",
        "inputSchema": {
            "type": "object",
            "properties": {"workflow": {"type": "object"}},
            "required": ["workflow"],
        },
    },
    {
        "name": "simulate_run",
        "description": "Execute a workflow in Simulate Mode (zero real side effects) and return what would be sent/written plus the plain-English narrative.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workflow_id": {"type": "string"},
                "payload": {"type": "object"},
            },
            "required": ["workflow_id"],
        },
    },
    {
        "name": "get_run",
        "description": "Retrieve an execution's node results and deterministic plain-English run narrative.",
        "inputSchema": {
            "type": "object",
            "properties": {"execution_id": {"type": "string"}},
            "required": ["execution_id"],
        },
    },
    {
        "name": "lint_workflow",
        "description": "Run FlowForge's static security & governance linter on a workflow.",
        "inputSchema": {
            "type": "object",
            "properties": {"workflow_id": {"type": "string"}},
            "required": ["workflow_id"],
        },
    },
    {
        "name": "diff_versions",
        "description": "Diff two versions of a workflow (nodes added/removed/modified, config changes, and edge changes).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workflow_id": {"type": "string"},
                "from_version": {"type": "integer"},
                "to_version": {"type": "integer"},
            },
            "required": ["workflow_id", "from_version"],
        },
    },
]

MCP_AUTHORING_TOOL_NAMES = {t["name"] for t in MCP_AUTHORING_TOOL_SPECS}


def _mcp_ok(payload: Any, *, is_error: bool = False) -> dict[str, Any]:
    return {
        "isError": is_error,
        "content": [{"type": "text", "text": json.dumps(payload, indent=2, default=str)}],
    }


async def handle_mcp_authoring_tool(
    tool_name: str,
    args: dict[str, Any],
    *,
    store: Any,
    extract_final_output_fn: Any,
) -> dict[str, Any]:
    """Dispatch one of the 10 built-in MCP authoring tools."""
    if tool_name == "list_nodes":
        cat_filter = str(args.get("category") or "").strip().lower()
        nodes = [
            {
                "type": n["type"],
                "label": n.get("label", n["type"]),
                "category": n.get("category", "Actions"),
                "description": n.get("description", ""),
                "outputs": n.get("outputs", ["main"]),
            }
            for n in ff_nodes.NODE_CATALOG
            if not cat_filter or str(n.get("category", "")).lower() == cat_filter
        ]
        return _mcp_ok({"count": len(nodes), "nodes": nodes})

    if tool_name == "get_node_schema":
        ntype = str(args.get("node_type") or "").strip()
        sch = build_node_json_schema(ntype)
        if not sch:
            return _mcp_ok({"error": f"Unknown node type: {ntype}"}, is_error=True)
        return _mcp_ok(sch)

    if tool_name == "get_workflow":
        wf_id = str(args.get("workflow_id") or "").strip()
        wf = store.get_workflow(wf_id)
        if not wf:
            return _mcp_ok({"error": f"Workflow not found: {wf_id}"}, is_error=True)
        return _mcp_ok(wf)

    if tool_name == "validate_workflow":
        wf_obj = args.get("workflow") if isinstance(args.get("workflow"), dict) else args
        errs = validate_workflow(wf_obj, for_run=False)
        return _mcp_ok({"valid": len(errs) == 0, "errors": errs})

    if tool_name == "create_workflow":
        wf_data = dict(args.get("workflow") if isinstance(args.get("workflow"), dict) else args)
        errs = validate_workflow(wf_data, for_run=False)
        if errs and not is_draft_workflow(wf_data):
            return _mcp_ok({"valid": False, "errors": errs}, is_error=True)
        saved = store.save_workflow(wf_data)
        vers = store.list_workflow_versions(saved["id"], limit=1)
        vnum = vers[0]["version_num"] if vers else 1
        summary = vers[0]["summary"] if vers else "Created via MCP"
        audit = store.record_authoring_audit("mcp", "create_workflow", saved["id"], vnum, summary)
        return _mcp_ok({"valid": len(errs) == 0, "validation_errors": errs, "version_num": vnum, "audit": audit, "workflow": saved})

    if tool_name == "update_workflow":
        wf_id = str(args.get("workflow_id") or (args.get("workflow") or {}).get("id") or "").strip()
        existing = store.get_workflow(wf_id)
        if not existing:
            return _mcp_ok({"error": f"Workflow not found: {wf_id}"}, is_error=True)
        patch_obj = dict(args.get("workflow") if isinstance(args.get("workflow"), dict) else args)
        patch_obj.pop("workflow_id", None)
        merged = {**existing, **patch_obj, "id": wf_id}
        if "settings" in patch_obj and isinstance(patch_obj["settings"], dict):
            merged["settings"] = {**(existing.get("settings") or {}), **patch_obj["settings"]}
        errs = validate_workflow(merged, for_run=False)
        if errs and not is_draft_workflow(merged):
            return _mcp_ok({"valid": False, "errors": errs}, is_error=True)
        saved = store.save_workflow(merged)
        vers = store.list_workflow_versions(saved["id"], limit=1)
        vnum = vers[0]["version_num"] if vers else 1
        summary = vers[0]["summary"] if vers else "Updated via MCP"
        audit = store.record_authoring_audit("mcp", "update_workflow", saved["id"], vnum, summary)
        return _mcp_ok({"valid": len(errs) == 0, "validation_errors": errs, "version_num": vnum, "audit": audit, "workflow": saved})

    if tool_name == "simulate_run":
        wf_id = str(args.get("workflow_id") or "").strip()
        wf = store.get_workflow(wf_id)
        if not wf:
            return _mcp_ok({"error": f"Workflow not found: {wf_id}"}, is_error=True)
        errs = validate_workflow(wf, for_run=True)
        if errs:
            return _mcp_ok({"valid": False, "errors": errs}, is_error=True)
        payload = args.get("payload") if isinstance(args.get("payload"), dict) else None
        rec = await run_workflow(
            wf,
            store.get_secrets_map(),
            trigger_type="mcp_simulate",
            trigger_payload=payload,
            store=store,
            simulate=True,
        )
        saved = store.save_execution(rec)
        would_send: list[dict[str, Any]] = []
        for nid, nr in (saved.get("node_results") or {}).items():
            for port, plist in (nr.get("outputs") or {}).items():
                for it in plist:
                    if isinstance(it, dict) and it.get("simulated"):
                        would_send.append({"node_id": nid, "node_name": nr.get("name"), "port": port, **it})
        return _mcp_ok(
            {
                "execution_id": saved["id"],
                "status": saved["status"],
                "simulated": True,
                "would_send": would_send,
                "final_output": extract_final_output_fn(wf, saved),
                "narrative": build_run_narrative(saved),
            },
            is_error=saved["status"] != "success",
        )

    if tool_name == "get_run":
        ex_id = str(args.get("execution_id") or "").strip()
        ex = store.get_execution(ex_id)
        if not ex:
            return _mcp_ok({"error": f"Execution not found: {ex_id}"}, is_error=True)
        return _mcp_ok(
            {
                "execution_id": ex["id"],
                "workflow_id": ex["workflow_id"],
                "workflow_name": ex["workflow_name"],
                "status": ex["status"],
                "duration_ms": ex["duration_ms"],
                "narrative": build_run_narrative(ex),
                "node_results": ex["node_results"],
            }
        )

    if tool_name == "lint_workflow":
        wf_id = str(args.get("workflow_id") or "").strip()
        wf = store.get_workflow(wf_id)
        if not wf:
            return _mcp_ok({"error": f"Workflow not found: {wf_id}"}, is_error=True)
        return _mcp_ok(lint_workflow(wf))

    if tool_name == "diff_versions":
        wf_id = str(args.get("workflow_id") or "").strip()
        from_v = int(args.get("from_version") or 1)
        v1 = store.get_workflow_version(wf_id, from_v)
        if not v1:
            return _mcp_ok({"error": f"Version v{from_v} not found for workflow {wf_id}"}, is_error=True)
        if args.get("to_version") is not None:
            to_v = int(args["to_version"])
            v2 = store.get_workflow_version(wf_id, to_v)
            if not v2:
                return _mcp_ok({"error": f"Version v{to_v} not found for workflow {wf_id}"}, is_error=True)
            snap2 = v2["snapshot"]
        else:
            vers = store.list_workflow_versions(wf_id, limit=1)
            to_v = vers[0]["version_num"] if vers else from_v
            v2 = store.get_workflow_version(wf_id, to_v)
            snap2 = v2["snapshot"] if v2 else v1["snapshot"]
        diff = diff_workflow_versions(v1["snapshot"], snap2)
        return _mcp_ok({"workflow_id": wf_id, "from_version": from_v, "to_version": to_v, **diff})

    return _mcp_ok({"error": f"Unknown authoring tool: {tool_name}"}, is_error=True)
