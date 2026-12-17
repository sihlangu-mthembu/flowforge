"""Import n8n workflow JSON files into FlowForge's native node/edge graph."""

from __future__ import annotations

import json
import uuid
from typing import Any

N8N_TYPE_MAP = {
    "n8n-nodes-base.manualTrigger": "manual_trigger",
    "n8n-nodes-base.webhook": "webhook_trigger",
    "n8n-nodes-base.scheduleTrigger": "schedule_trigger",
    "n8n-nodes-base.cron": "schedule_trigger",
    "n8n-nodes-base.httpRequest": "http_request",
    "n8n-nodes-base.if": "if_branch",
    "n8n-nodes-base.switch": "switch",
    "n8n-nodes-base.set": "set_fields",
    "n8n-nodes-base.code": "code_python",
    "n8n-nodes-base.function": "code_python",
    "n8n-nodes-base.wait": "delay",
    "n8n-nodes-base.filter": "filter_items",
    "n8n-nodes-base.splitOut": "split_out",
    "n8n-nodes-base.itemLists": "split_out",
    "n8n-nodes-base.merge": "merge_items",
    "n8n-nodes-base.slack": "notify_webhook",
    "n8n-nodes-base.discord": "notify_webhook",
    "n8n-nodes-base.sqlite": "sql_query",
}


def import_n8n_workflow(raw: dict[str, Any]) -> dict[str, Any]:
    """Convert an exported n8n workflow JSON into a FlowForge workflow dict."""
    n8n_nodes = raw.get("nodes") or []
    n8n_conns = raw.get("connections") or {}

    name_to_id: dict[str, str] = {}
    ff_nodes: list[dict[str, Any]] = []

    for idx, n in enumerate(n8n_nodes):
        nid = str(n.get("id") or f"n_{idx + 1}")
        label = str(n.get("name") or f"Node {idx + 1}")
        name_to_id[label] = nid
        raw_type = str(n.get("type") or "")
        ff_type = N8N_TYPE_MAP.get(raw_type, "set_fields")

        pos = n.get("position") or [120 + idx * 260, 160]
        x = float(pos[0]) if len(pos) > 0 else 120 + idx * 260
        y = float(pos[1]) if len(pos) > 1 else 160
        params = n.get("parameters") or {}

        cfg: dict[str, Any] = {}
        if ff_type == "http_request":
            cfg = {
                "method": str(params.get("method") or "GET").upper(),
                "url": str(params.get("url") or ""),
                "headers": "{}",
                "body": "",
                "timeout": 15,
            }
        elif ff_type == "set_fields":
            cfg = {
                "fields": json.dumps({"imported_from": raw_type or "n8n"}, indent=2),
                "keep_existing": True,
            }
        elif ff_type == "code_python":
            js_or_py = params.get("jsCode") or params.get("pythonCode") or ""
            cfg = {
                "code": f"# Imported from n8n ({raw_type})\nresult = items\n" + (f"# Original:\n# {js_or_py[:200]}" if js_or_py else "")
            }
        elif ff_type == "if_branch":
            cfg = {"left": "{{ $json.value }}", "operator": "exists", "right": ""}
        elif ff_type == "delay":
            cfg = {"seconds": float(params.get("amount", 1))}

        ff_nodes.append(
            {
                "id": nid,
                "type": ff_type,
                "name": label,
                "x": max(40, min(2000, x)),
                "y": max(40, min(1200, y)),
                "config": cfg,
            }
        )

    ff_edges: list[dict[str, Any]] = []
    for src_name, conn_map in n8n_conns.items():
        src_id = name_to_id.get(src_name)
        if not src_id or not isinstance(conn_map, dict):
            continue
        src_node = next((x for x in ff_nodes if x["id"] == src_id), None)
        main_branches = conn_map.get("main") or []
        for branch_idx, targets in enumerate(main_branches):
            if not isinstance(targets, list):
                continue
            handle = "main"
            if src_node and src_node["type"] == "if_branch":
                handle = "true" if branch_idx == 0 else "false"
            elif src_node and src_node["type"] == "switch":
                handle = f"route_{branch_idx}" if branch_idx < 2 else "fallback"
            for tgt in targets:
                dst_id = name_to_id.get(str(tgt.get("node") or ""))
                if dst_id:
                    ff_edges.append(
                        {
                            "id": f"e_{uuid.uuid4().hex[:8]}",
                            "source": src_id,
                            "sourceHandle": handle,
                            "target": dst_id,
                            "targetHandle": "main",
                        }
                    )

    return {
        "name": str(raw.get("name") or "Imported n8n Workflow"),
        "description": f"Imported from n8n JSON ({len(ff_nodes)} nodes, {len(ff_edges)} connections).",
        "active": False,
        "nodes": ff_nodes,
        "edges": ff_edges,
    }
