"""B5: Wider 50+ node n8n JSON importer with expression conversion and migration report."""

from __future__ import annotations

import json
import re
from typing import Any

N8N_TYPE_MAP: dict[str, str] = {
    # Triggers
    "n8n-nodes-base.manualTrigger": "manual_trigger",
    "n8n-nodes-base.webhook": "webhook_trigger",
    "n8n-nodes-base.scheduleTrigger": "schedule_trigger",
    "n8n-nodes-base.cron": "schedule_trigger",
    "n8n-nodes-base.interval": "schedule_trigger",
    "n8n-nodes-base.executeWorkflowTrigger": "manual_trigger",
    "n8n-nodes-base.errorTrigger": "manual_trigger",
    "n8n-nodes-base.formTrigger": "webhook_trigger",
    # Core Actions & Integrations
    "n8n-nodes-base.httpRequest": "http_request",
    "n8n-nodes-base.respondToWebhook": "respond_webhook",
    "n8n-nodes-base.code": "code_python",
    "n8n-nodes-base.function": "code_python",
    "n8n-nodes-base.functionItem": "code_python",
    "n8n-nodes-base.slack": "notify_webhook",
    "n8n-nodes-base.discord": "notify_webhook",
    "n8n-nodes-base.microsoftTeams": "ms_graph",
    "n8n-nodes-base.microsoftOutlook": "ms_graph",
    "n8n-nodes-base.microsoftOneDrive": "ms_graph",
    "n8n-nodes-base.microsoftExcel": "ms_graph",
    "n8n-nodes-base.gmail": "google_workspace",
    "n8n-nodes-base.googleDrive": "google_workspace",
    "n8n-nodes-base.googleSheets": "google_workspace",
    "n8n-nodes-base.googleCalendar": "google_workspace",
    "n8n-nodes-base.ftp": "sftp_transfer",
    "n8n-nodes-base.sftp": "sftp_transfer",
    "n8n-nodes-base.localFileTrigger": "folder_watcher",
    "n8n-nodes-base.emailSend": "smtp_send",
    "n8n-nodes-base.sendEmail": "smtp_send",
    "n8n-nodes-base.readWriteFile": "file_io",
    "n8n-nodes-base.readBinaryFile": "file_io",
    "n8n-nodes-base.writeBinaryFile": "file_io",
    "n8n-nodes-base.extractFromFile": "extract_file",
    "n8n-nodes-base.convertToFile": "convert_to_file",
    "n8n-nodes-base.compression": "compress_zip",
    "n8n-nodes-base.sqlite": "sql_query",
    "n8n-nodes-base.postgres": "db_query",
    "n8n-nodes-base.mySql": "db_query",
    "n8n-nodes-base.microsoftSql": "db_query",
    "n8n-nodes-base.rssFeedRead": "plugin_rss_feed",
    "n8n-nodes-base.spreadsheetFile": "extract_file",
    # Logic & Flow Control
    "n8n-nodes-base.if": "if_branch",
    "n8n-nodes-base.switch": "switch",
    "n8n-nodes-base.wait": "wait_resume",
    "n8n-nodes-base.executeWorkflow": "sub_workflow",
    "n8n-nodes-base.splitInBatches": "loop_paginate",
    "n8n-nodes-base.noOp": "no_op",
    "n8n-nodes-base.stopAndError": "stop_and_error",
    # Data Transformations
    "n8n-nodes-base.set": "set_fields",
    "n8n-nodes-base.filter": "filter_items",
    "n8n-nodes-base.splitOut": "split_out",
    "n8n-nodes-base.itemLists": "split_out",
    "n8n-nodes-base.merge": "merge_items",
    "n8n-nodes-base.aggregate": "aggregate",
    "n8n-nodes-base.summarize": "summarize",
    "n8n-nodes-base.sort": "sort_items",
    "n8n-nodes-base.limit": "limit_items",
    "n8n-nodes-base.removeDuplicates": "remove_duplicates",
    "n8n-nodes-base.renameKeys": "rename_keys",
    "n8n-nodes-base.compareDatasets": "compare_datasets",
    "n8n-nodes-base.dateTime": "date_time",
    "n8n-nodes-base.crypto": "crypto_hash",
    "n8n-nodes-base.html": "html_extract",
    "n8n-nodes-base.xml": "xml_json",
    "n8n-nodes-base.markdown": "markdown_html",
    "n8n-nodes-base.editImage": "edit_image",
    # AI / LangChain n8n nodes
    "@n8n/n8n-nodes-langchain.lmChatOpenAi": "ai_llm",
    "@n8n/n8n-nodes-langchain.lmChatGoogleGemini": "ai_llm",
    "@n8n/n8n-nodes-langchain.lmChatAnthropic": "ai_llm",
    "@n8n/n8n-nodes-langchain.lmChatOllama": "ai_llm",
    "@n8n/n8n-nodes-langchain.openAi": "ai_llm",
    "@n8n/n8n-nodes-langchain.agent": "ai_agent",
    "@n8n/n8n-nodes-langchain.informationExtractor": "structured_extract",
}

_N8N_DOLLAR_NODE_RE = re.compile(r"\$\(\s*['\"]([^'\"]+)['\"]\s*\)\.item\.json\.([A-Za-z0-9_.]+)")
_N8N_BRACKET_PROP_RE = re.compile(r"\$json\[['\"]([A-Za-z0-9_]+)['\"]\]")


def convert_n8n_expression(val: Any) -> tuple[Any, int]:
    """Convert common n8n JS expressions (`={{ ... }}`, `$('Node').item.json.x`) into FlowForge expressions."""
    if not isinstance(val, str):
        return val, 0
    s = val
    changes = 0
    if s.startswith("={{") and s.endswith("}}"):
        s = s[1:]
        changes += 1
    elif s.startswith("=") and "{{" in s:
        s = s[1:]
        changes += 1
    new_s, n1 = _N8N_DOLLAR_NODE_RE.subn(r'$node["\1"].item.\2', s)
    new_s, n2 = _N8N_BRACKET_PROP_RE.subn(r"$json.\1", new_s)
    changes += n1 + n2
    return new_s, changes


def import_n8n_workflow(raw: dict[str, Any]) -> dict[str, Any]:
    """Convert an exported n8n workflow JSON into FlowForge format with a detailed migration report."""
    n8n_nodes = raw.get("nodes") or []
    n8n_conns = raw.get("connections") or {}

    name_to_id: dict[str, str] = {}
    ff_nodes: list[dict[str, Any]] = []
    unmapped: list[dict[str, str]] = []
    warnings: list[str] = []
    expr_conversions = 0

    for idx, n in enumerate(n8n_nodes):
        nid = f"imp_{idx + 1}"
        name = str(n.get("name") or f"Node {idx + 1}")
        name_to_id[name] = nid
        n8n_type = str(n.get("type") or "")
        ff_type = N8N_TYPE_MAP.get(n8n_type)
        if not ff_type:
            ff_type = "no_op"
            unmapped.append({"name": name, "n8n_type": n8n_type, "fallback": "no_op"})
            warnings.append(f"Node '{name}' ({n8n_type}) has no direct mapping; imported as No Operation placeholder.")

        pos = n.get("position") or [80 + idx * 240, 180]
        params = n.get("parameters") or {}
        cfg: dict[str, Any] = {}

        if ff_type == "http_request":
            url_v, c1 = convert_n8n_expression(params.get("url") or "https://example.com")
            expr_conversions += c1
            cfg = {"method": str(params.get("method") or "GET").upper(), "url": str(url_v), "headers": "{}", "body": "", "timeout": 15}
        elif ff_type == "if_branch":
            cfg = {"left": "{{ $json.amount }}", "operator": "gt", "right": "0"}
            conds = params.get("conditions")
            if isinstance(conds, dict) and conds.get("conditions"):
                first = conds["conditions"][0]
                lv, c1 = convert_n8n_expression(first.get("leftValue", "{{ $json.amount }}"))
                rv, c2 = convert_n8n_expression(first.get("rightValue", "0"))
                expr_conversions += c1 + c2
                cfg = {"left": str(lv), "operator": "equals", "right": str(rv)}
        elif ff_type == "set_fields":
            assigns = (params.get("assignments") or {}).get("assignments") or []
            fdict = {}
            for a in assigns:
                if isinstance(a, dict) and a.get("name"):
                    cv, c1 = convert_n8n_expression(a.get("value", ""))
                    expr_conversions += c1
                    fdict[str(a["name"])] = cv
            cfg = {"fields": json.dumps(fdict or {"imported_from": n8n_type}), "keep_existing": True}
        elif ff_type == "code_python":
            js_code = params.get("jsCode") or params.get("functionCode") or ""
            if js_code:
                warnings.append(f"Node '{name}' contained JavaScript code; preserved as comments inside Python Code node for manual review.")
            cfg = {"code": f"# Imported from n8n ({n8n_type}):\n" + "\n".join(f"# {ln}" for ln in str(js_code).splitlines()) + "\nresult = items"}
        elif ff_type == "webhook_trigger":
            cfg = {"sample_payload": "{}", "allowed_methods": str(params.get("httpMethod") or "POST").upper()}
        elif ff_type == "respond_webhook":
            cfg = {"status_code": int(params.get("responseCode") or 200), "headers": '{"Content-Type": "application/json"}', "body": '{"ok": true}'}
        elif ff_type == "manual_trigger":
            cfg = {"payload": '{"imported": true}'}
        elif ff_type == "schedule_trigger":
            cfg = {"interval_seconds": 60, "cron": ""}
        elif ff_type == "wait_resume":
            cfg = {"mode": "duration", "seconds": float(params.get("amount") or 10)}
        elif ff_type == "limit_items":
            cfg = {"limit": int(params.get("maxItems") or 10), "offset": 0}
        elif ff_type == "sort_items":
            cfg = {"field": str(params.get("fieldName") or "id"), "order": "asc"}
        elif ff_type == "ai_llm":
            prov = "anthropic" if "Anthropic" in n8n_type else ("gemini" if "Gemini" in n8n_type else ("ollama" if "Ollama" in n8n_type else "openai"))
            cfg = {"provider": prov, "model": str(params.get("model") or "llama3.2"), "prompt": "{{ $json }}"}

        ff_nodes.append({
            "id": nid,
            "type": ff_type,
            "name": name,
            "x": int(pos[0]) if len(pos) > 0 else 80 + idx * 240,
            "y": int(pos[1]) if len(pos) > 1 else 180,
            "config": cfg,
        })

    ff_edges: list[dict[str, Any]] = []
    e_idx = 0
    for src_name, conn_obj in n8n_conns.items():
        src_id = name_to_id.get(src_name)
        if not src_id or not isinstance(conn_obj, dict):
            continue
        src_node = next((x for x in ff_nodes if x["id"] == src_id), None)
        main_ports = conn_obj.get("main") or []
        for out_i, targets in enumerate(main_ports):
            if not isinstance(targets, list):
                continue
            handle = "main"
            if src_node and src_node["type"] == "if_branch":
                handle = "true" if out_i == 0 else "false"
            elif src_node and src_node["type"] == "switch":
                handle = f"route_{out_i}" if out_i < 2 else "fallback"
            for t in targets:
                tgt_id = name_to_id.get(str(t.get("node") or ""))
                if tgt_id:
                    e_idx += 1
                    ff_edges.append({
                        "id": f"ie_{e_idx}",
                        "source": src_id,
                        "sourceHandle": handle,
                        "target": tgt_id,
                        "targetHandle": "main",
                    })

    return {
        "name": str(raw.get("name") or "Imported n8n Workflow"),
        "description": f"Imported from n8n JSON ({len(ff_nodes)} nodes, {len(ff_edges)} edges).",
        "active": False,
        "nodes": ff_nodes,
        "edges": ff_edges,
        "import_report": {
            "total_nodes": len(ff_nodes),
            "mapped_nodes": len(ff_nodes) - len(unmapped),
            "unmapped_nodes": unmapped,
            "converted_expressions": expr_conversions,
            "warnings": warnings,
        },
    }
