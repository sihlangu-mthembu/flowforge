"""Phase 6.4: Static Workflow Linter (cli.py lint & /api/workflows/{id}/lint)."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from typing import Any

_SECRET_LEAK_PATTERNS = [
    (re.compile(r"\bsk-[A-Za-z0-9_\-]{16,}\b"), "Hardcoded OpenAI/Anthropic-style secret key"),
    (re.compile(r"\bAIza[0-9A-Za-z\-_]{20,}\b"), "Hardcoded Google/Gemini API key"),
    (re.compile(r"\bghp_[A-Za-z0-9]{20,}\b"), "Hardcoded GitHub PAT"),
    (re.compile(r"\bBearer\s+[A-Za-z0-9._\-]{20,}\b"), "Hardcoded Bearer token in plain config"),
]

_EXTERNAL_SEND_NODES = {"notify_webhook", "smtp_send", "ms_graph", "google_workspace"}
_EXTERNAL_CALL_NODES = {"http_request", "notify_webhook", "smtp_send", "ms_graph", "google_workspace", "sftp_transfer"}
_AI_NODES = {"ai_llm", "ai_agent", "structured_extract", "rag_answer"}


def _ancestors(node_id: str, edges: list[dict[str, Any]]) -> set[str]:
    rev: dict[str, list[str]] = defaultdict(list)
    for e in edges:
        if e.get("source") and e.get("target"):
            rev[e["target"]].append(e["source"])
    seen: set[str] = set()
    stack = list(rev.get(node_id, []))
    while stack:
        cur = stack.pop()
        if cur not in seen:
            seen.add(cur)
            stack.extend(rev.get(cur, []))
    return seen


def lint_workflow(workflow: dict[str, Any]) -> dict[str, Any]:
    """Audit a workflow for security, governance, and reliability issues."""
    nodes = workflow.get("nodes") or []
    edges = workflow.get("edges") or []
    by_id = {n["id"]: n for n in nodes}
    outgoing_handles: dict[str, set[str]] = defaultdict(set)
    for e in edges:
        if e.get("source"):
            outgoing_handles[e["source"]].add(e.get("sourceHandle") or "main")

    issues: list[dict[str, Any]] = []
    allowed_hosts = {
        h.strip().lower()
        for h in ((workflow.get("settings") or {}).get("allowed_hosts") or [])
        if str(h).strip()
    }

    for n in nodes:
        nid = n["id"]
        ntype = n.get("type", "")
        name = n.get("name") or ntype
        cfg = n.get("config") or {}
        settings = n.get("settings") or {}
        cfg_str = json.dumps(cfg, default=str)

        # Rule 1: Hardcoded secrets in plain fields instead of {{ $secret.KEY }}
        for pat, desc in _SECRET_LEAK_PATTERNS:
            if pat.search(cfg_str):
                issues.append({
                    "severity": "error",
                    "rule": "no_hardcoded_secrets",
                    "node_id": nid,
                    "node_name": name,
                    "message": f"{desc} found in '{name}'. Move it into the Secrets Vault and reference {{{{ $secret.KEY }}}}.",
                })

        # Rule 2: Active workflow with pinned demo data left on a node
        if workflow.get("active") and n.get("pinned_output") is not None:
            issues.append({
                "severity": "error",
                "rule": "no_pinned_data_in_active_flow",
                "node_id": nid,
                "node_name": name,
                "message": f"Active workflow has pinned demo output on '{name}'. Unpin before production.",
            })

        # Rule 3: AI output sent externally with no Human Approval gate upstream
        if ntype in _EXTERNAL_SEND_NODES:
            anc = _ancestors(nid, edges)
            anc_types = {by_id[a].get("type") for a in anc if a in by_id}
            if (anc_types & _AI_NODES) and "human_approval" not in anc_types:
                issues.append({
                    "severity": "warning",
                    "rule": "ai_external_send_requires_approval",
                    "node_id": nid,
                    "node_name": name,
                    "message": f"'{name}' sends AI output externally without an upstream Human Approval gate.",
                })

        # Rule 4: External call with no error handling (no error port, no continue_on_fail, no workflow error_workflow_id)
        if ntype in _EXTERNAL_CALL_NODES:
            has_err_port = "error" in outgoing_handles.get(nid, set())
            has_cof = bool(settings.get("continue_on_fail") or cfg.get("continue_on_fail"))
            has_err_wf = bool((workflow.get("settings") or {}).get("error_workflow_id"))
            if not (has_err_port or has_cof or has_err_wf):
                issues.append({
                    "severity": "warning",
                    "rule": "external_call_needs_error_handling",
                    "node_id": nid,
                    "node_name": name,
                    "message": f"External call '{name}' has no error port, continue_on_fail, or workflow error handler.",
                })

        # Rule 5: Declared allowed_hosts check on HTTP Request URLs
        if ntype == "http_request" and allowed_hosts:
            url = str(cfg.get("url") or "")
            m = re.match(r"^https?://([^/:]+)", url, re.I)
            if m and m.group(1).lower() not in allowed_hosts:
                issues.append({
                    "severity": "error",
                    "rule": "http_host_allowlist",
                    "node_id": nid,
                    "node_name": name,
                    "message": f"HTTP host '{m.group(1)}' is not in workflow settings.allowed_hosts.",
                })

        # Rule 6: Warn on public unauthenticated webhooks
        if ntype == "webhook_trigger" and bool(cfg.get("public", False)) and not str(cfg.get("webhook_secret") or "").strip():
            issues.append({
                "severity": "warning",
                "rule": "public_webhook_no_auth",
                "node_id": nid,
                "node_name": name,
                "message": f"Webhook trigger '{name}' is marked public=true with no webhook_secret / HMAC auth.",
            })

        # Rule 7 (U2): Warn when IF/Switch treats a missing field as false/fallback and passes it downstream
        if ntype == "if_branch":
            op = str(cfg.get("operator") or "gt").lower()
            if op != "exists" and "false" in outgoing_handles.get(nid, set()):
                anc = _ancestors(nid, edges)
                has_exists_guard = any(
                    by_id[a].get("type") == "if_branch" and str((by_id[a].get("config") or {}).get("operator") or "").lower() == "exists"
                    for a in anc
                    if a in by_id
                )
                if not has_exists_guard:
                    issues.append({
                        "severity": "warning",
                        "rule": "unchecked_empty",
                        "node_id": nid,
                        "node_name": name,
                        "message": f"If Branch '{name}' ({op}) routes its 'false' branch downstream without checking field existence first; missing data may silently pass.",
                    })
        elif ntype == "switch" and "fallback" in outgoing_handles.get(nid, set()):
            issues.append({
                "severity": "warning",
                "rule": "unchecked_empty",
                "node_id": nid,
                "node_name": name,
                "message": f"Switch '{name}' routes missing/unknown values down 'fallback'; ensure missing fields route to review rather than auto-pass.",
            })

    errors = [i for i in issues if i["severity"] == "error"]
    warnings = [i for i in issues if i["severity"] == "warning"]
    return {
        "workflow_id": workflow.get("id", ""),
        "workflow_name": workflow.get("name", ""),
        "passed": len(errors) == 0,
        "error_count": len(errors),
        "warning_count": len(warnings),
        "issues": issues,
    }
