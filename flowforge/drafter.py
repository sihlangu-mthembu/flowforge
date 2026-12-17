"""A8: Natural-language workflow drafter with strict node-spec & edge validation + auto-layout."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from typing import Any

from flowforge.nodes import NODE_BY_TYPE


def _auto_layout_graph(nodes: list[dict[str, Any]], edges: list[dict[str, Any]]) -> None:
    indeg = {n["id"]: 0 for n in nodes}
    adj: dict[str, list[str]] = defaultdict(list)
    for e in edges:
        if e["source"] in indeg and e["target"] in indeg:
            adj[e["source"]].append(e["target"])
            indeg[e["target"]] += 1
    depth: dict[str, int] = {}
    q = [n["id"] for n in nodes if indeg[n["id"]] == 0]
    for nid in q:
        depth[nid] = 0
    head = 0
    while head < len(q):
        u = q[head]
        head += 1
        for v in adj[u]:
            depth[v] = max(depth.get(v, 0), depth.get(u, 0) + 1)
            indeg[v] -= 1
            if indeg[v] == 0:
                q.append(v)
    cols: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for n in nodes:
        cols[depth.get(n["id"], 0)].append(n)
    for col_idx, grp in cols.items():
        x = 60 + col_idx * 290
        total_h = (len(grp) - 1) * 155
        start_y = max(60, int(220 - total_h / 2))
        for i, n in enumerate(grp):
            n["x"] = x
            n["y"] = start_y + i * 155


def validate_draft_workflow(draft: dict[str, Any]) -> tuple[bool, list[str]]:
    """Validate every drafted node type, output handle, and edge against live NODE_BY_TYPE."""
    errors: list[str] = []
    nodes = draft.get("nodes") or []
    edges = draft.get("edges") or []
    if not nodes:
        return False, ["Draft workflow has no nodes"]
    by_id: dict[str, dict[str, Any]] = {}
    for n in nodes:
        nid = n.get("id")
        ntype = n.get("type")
        if not nid or not ntype:
            errors.append(f"Node missing id or type: {n}")
            continue
        if ntype not in NODE_BY_TYPE:
            errors.append(f"Unknown node type '{ntype}' rejected by schema validator")
            continue
        by_id[nid] = n
    for e in edges:
        s, t = e.get("source"), e.get("target")
        if s not in by_id or t not in by_id:
            errors.append(f"Invalid edge {s} -> {t}: missing node")
            continue
        handle = e.get("sourceHandle") or "main"
        valid_outs = NODE_BY_TYPE[by_id[s]["type"]].get("outputs") or ["main"]
        if handle not in valid_outs:
            errors.append(f"Invalid output port '{handle}' on node '{s}' (allowed: {valid_outs})")
    return len(errors) == 0, errors


def draft_workflow_from_prompt(description: str) -> dict[str, Any]:
    """Build a validated, auto-laid-out unsaved draft workflow from a plain-English description."""
    text = str(description or "").strip()
    low = text.lower()
    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []
    nid = 0

    def add_node(ntype: str, name: str, cfg: dict[str, Any] | None = None) -> str:
        nonlocal nid
        nid += 1
        node_id = f"d{nid}"
        spec = NODE_BY_TYPE[ntype]
        defaults = {f["name"]: f.get("default") for f in (spec.get("fields") or [])}
        nodes.append({"id": node_id, "type": ntype, "name": name, "x": 60, "y": 180, "config": {**defaults, **(cfg or {})}})
        return node_id

    def link(src: str, dst: str, handle: str = "main") -> None:
        edges.append({"id": f"de_{len(edges) + 1}", "source": src, "sourceHandle": handle, "target": dst, "targetHandle": "main"})

    # 1. Trigger selection
    if any(w in low for w in ("webhook", "http", "arrives", "upload", "api")):
        prev = add_node("webhook_trigger", "Incoming Webhook", {"allowed_methods": "POST"})
    elif any(w in low for w in ("every", "daily", "schedule", "cron", "hourly", "morning")):
        prev = add_node("schedule_trigger", "Scheduled Trigger", {"cron": "0 8 * * *"})
    else:
        prev = add_node("manual_trigger", "Manual Start")

    # 2. Binary PDF / Excel / File Extraction
    if any(w in low for w in ("pdf", "xlsx", "excel", "docx", "attachment")):
        fmt = "pdf" if "pdf" in low else ("xlsx" if ("xlsx" in low or "excel" in low) else "docx")
        ext_id = add_node("extract_file", f"Extract {fmt.upper()}", {"format": fmt})
        link(prev, ext_id)
        prev = ext_id

    # 3. Guardrails / PII / POPIA
    if any(w in low for w in ("pii", "popia", "sa id", "guardrail", "redact", "injection")):
        g_id = add_node("guardrails", "POPIA Guardrails", {"mask_pii": True, "check_injection": True})
        link(prev, g_id)
        prev = g_id
        prev_handle = "pass"
    else:
        prev_handle = "main"

    # 4. Structured Extraction with VAT / arithmetic verification
    if any(w in low for w in ("extract", "invoice", "vat", "supplier", "total")):
        rules = "subtotal + vat == total\nsubtotal * 0.15 == vat" if "15%" in low or "vat" in low else "subtotal + vat == total"
        se_id = add_node("structured_extract", "Checked Extraction", {"arithmetic_rules": rules})
        link(prev, se_id, prev_handle)
        prev = se_id
        # Route review exceptions to approval or alert
        if any(w in low for w in ("teams", "slack", "discord", "notify", "exception", "alert")):
            ex_id = add_node("notify_webhook", "Post Exception Alert", {"channel": "slack" if "slack" in low else "discord", "message": "Extraction exception: {{ $json.check_reasons }}"})
            link(se_id, ex_id, "review")
        elif any(w in low for w in ("approv", "human", "review", "sign-off")):
            ap_id = add_node("human_approval", "Human Review")
            link(se_id, ap_id, "review")
        prev_handle = "auto"
    elif any(w in low for w in ("mandate", "data quality", "tool", "cli")):
        rt_id = add_node("run_tool", "Run Governance Tool", {"tool_name": "mandate_check" if "mandate" in low else "data_quality_monitor"})
        link(prev, rt_id, prev_handle)
        prev = rt_id
        prev_handle = "ok"
    elif any(w in low for w in ("summarize", "ai", "llm", "classify")):
        ai_id = add_node("ai_llm", "AI Summary", {"provider": "ollama", "model": "llama3.2"})
        link(prev, ai_id, prev_handle)
        prev = ai_id
        prev_handle = "main"

    # 5. Final Action (Approval / Email / CSV / Webhook reply)
    if any(w in low for w in ("approv", "sign-off")) and not any(n["type"] == "human_approval" for n in nodes):
        ap_id = add_node("human_approval", "Manager Sign-Off")
        link(prev, ap_id, prev_handle)
        prev = ap_id
        prev_handle = "approved"

    if any(w in low for w in ("email", "smtp")):
        em_id = add_node("smtp_send", "Send Email")
        link(prev, em_id, prev_handle)
        prev = em_id
        prev_handle = "main"
    elif any(w in low for w in ("csv", "export")):
        cv_id = add_node("convert_to_file", "Export CSV", {"format": "csv", "file_name": "output.csv"})
        link(prev, cv_id, prev_handle)
        prev = cv_id
        prev_handle = "main"
    elif any(w in low for w in ("respond", "return", "reply")):
        rw_id = add_node("respond_webhook", "Respond JSON", {"status_code": 200})
        link(prev, rw_id, prev_handle)
    else:
        fin_id = add_node("set_fields", "Finalize Output", {"fields": '{"status": "completed", "processed_at": "{{ $now }}"}'})
        link(prev, fin_id, prev_handle)

    _auto_layout_graph(nodes, edges)
    short_title = re.sub(r"\s+", " ", text)[:48].strip() or "Drafted Workflow"
    draft = {
        "name": f"Draft: {short_title}",
        "description": f"Drafted from prompt: {text}",
        "active": False,
        "nodes": nodes,
        "edges": edges,
        "unsaved": True,
    }
    ok, errs = validate_draft_workflow(draft)
    if not ok:
        raise ValueError(f"Draft failed validation: {'; '.join(errs)}")
    return draft
