"""Part 4: Policy-as-Code (policies.toml) enforced at save and run time with time-bound exceptions."""

from __future__ import annotations

import json
import re
import tomllib
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_POLICIES_TOML = ROOT_DIR / "policies.toml"

_SECRET_PATTERNS = [
    (re.compile(r"\bsk-[A-Za-z0-9_\-]{16,}\b"), "Hardcoded OpenAI/Anthropic secret key"),
    (re.compile(r"\bAIza[0-9A-Za-z\-_]{20,}\b"), "Hardcoded Google/Gemini API key"),
    (re.compile(r"\bghp_[A-Za-z0-9]{20,}\b"), "Hardcoded GitHub PAT"),
    (re.compile(r"\bBearer\s+[A-Za-z0-9._\-]{20,}\b"), "Hardcoded Bearer token in plain config"),
]
_AI_NODES = {"ai_llm", "ai_agent", "structured_extract", "rag_answer"}
_CHECK_OR_APPROVAL_NODES = {"human_approval", "structured_extract", "rag_answer", "number_check", "guardrails"}
_OUTBOUND_NODES = {"notify_webhook", "smtp_send", "ms_graph", "google_workspace"}


def load_policies(toml_path: Path | None = None) -> dict[str, Any]:
    path = Path(toml_path) if toml_path is not None else DEFAULT_POLICIES_TOML
    if not path.exists():
        return {"rules": {}, "exceptions": []}
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    return {
        "rules": raw.get("rules") or {},
        "exceptions": list(raw.get("exceptions") or []),
    }


def _has_active_exception(
    rule: str,
    workflow_id: str,
    exceptions: list[dict[str, Any]],
    now_dt: datetime,
) -> bool:
    for ex in exceptions:
        if not isinstance(ex, dict):
            continue
        if str(ex.get("rule") or "").strip() != rule:
            continue
        ex_wf = str(ex.get("workflow_id") or "*").strip()
        if ex_wf not in ("*", workflow_id):
            continue
        exp_raw = str(ex.get("expires_at") or "").strip()
        if not exp_raw:
            continue
        try:
            exp_iso = exp_raw[:-1] + "+00:00" if exp_raw.endswith("Z") else exp_raw
            exp_dt = datetime.fromisoformat(exp_iso)
            if exp_dt.tzinfo is None:
                exp_dt = exp_dt.replace(tzinfo=timezone.utc)
            if exp_dt > now_dt:
                return True
        except ValueError:
            continue
    return False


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


def _has_path_without_gate(
    src_id: str,
    dst_id: str,
    edges: list[dict[str, Any]],
    by_id: dict[str, dict[str, Any]],
    gate_types: set[str],
) -> bool:
    """Return True if there is a directed path from src_id to dst_id that does NOT pass through any node in gate_types."""
    adj: dict[str, list[str]] = defaultdict(list)
    for e in edges:
        if e.get("source") and e.get("target"):
            adj[e["source"]].append(e["target"])
    stack = [src_id]
    visited: set[str] = set()
    while stack:
        cur = stack.pop()
        if cur in visited:
            continue
        visited.add(cur)
        for nxt in adj.get(cur, []):
            if nxt == dst_id:
                return True
            if nxt in by_id and by_id[nxt].get("type") in gate_types:
                continue
            stack.append(nxt)
    return False


def evaluate_policies(
    workflow: dict[str, Any],
    *,
    toml_path: Path | None = None,
    now_dt: datetime | None = None,
) -> list[dict[str, Any]]:
    """Enforce policies.toml rules against a workflow; returns list of blocking policy violations."""
    cfg_doc = load_policies(toml_path)
    rules = cfg_doc.get("rules") or {}
    wf_id = str(workflow.get("id") or "")
    wf_exceptions = list((workflow.get("settings") or {}).get("policy_exceptions") or [])
    all_exceptions = list(cfg_doc.get("exceptions") or []) + wf_exceptions
    now = now_dt or datetime.now(timezone.utc)

    nodes = workflow.get("nodes") or []
    edges = workflow.get("edges") or []
    by_id = {n["id"]: n for n in nodes if isinstance(n, dict) and n.get("id")}
    violations: list[dict[str, Any]] = []

    def _add(rule: str, node_id: str | None, problem: str, fix: str) -> None:
        if _has_active_exception(rule, wf_id, all_exceptions, now):
            return
        violations.append({"rule": rule, "node_id": node_id, "field": f"policy.{rule}", "problem": problem, "fix": fix})

    # Policy 1: No plaintext secrets in config fields
    if rules.get("no_plaintext_secrets", True):
        for n in nodes:
            cfg_str = json.dumps(n.get("config") or {}, default=str)
            for pat, desc in _SECRET_PATTERNS:
                if pat.search(cfg_str):
                    _add(
                        "no_plaintext_secrets",
                        n.get("id"),
                        f"Policy violation: {desc} in node '{n.get('name') or n.get('id')}'.",
                        "Store the secret in the FlowForge vault and reference {{ $secret.KEY }}.",
                    )

    # Policy 2: AI output cannot reach outbound node without approval or deterministic check in between
    if rules.get("require_approval_or_check_for_ai_outbound", True):
        ai_ids = [n["id"] for n in nodes if n.get("type") in ("ai_llm", "ai_agent")]
        out_ids = [n["id"] for n in nodes if n.get("type") in _OUTBOUND_NODES]
        for aid in ai_ids:
            for oid in out_ids:
                if _has_path_without_gate(aid, oid, edges, by_id, _CHECK_OR_APPROVAL_NODES):
                    _add(
                        "require_approval_or_check_for_ai_outbound",
                        oid,
                        f"Policy violation: AI node '{aid}' reaches outbound node '{oid}' without a Human Approval or Check node in between.",
                        "Insert a human_approval, guardrails, number_check, or structured_extract gate before sending externally.",
                    )

    # Policy 3: Personal info / PII flows must pass guardrails before any model call
    if rules.get("require_guardrails_before_llm", False):
        for n in nodes:
            if n.get("type") in ("ai_llm", "ai_agent"):
                anc = _ancestors(n["id"], edges)
                if not any(by_id.get(a, {}).get("type") == "guardrails" for a in anc):
                    _add(
                        "require_guardrails_before_llm",
                        n["id"],
                        f"Policy violation: LLM node '{n.get('name') or n['id']}' has no upstream POPIA Guardrails node.",
                        "Place a guardrails node upstream of the LLM node to mask PII before model calls.",
                    )

    # Policy 4: External HTTP hosts allowlist
    allowed_hosts = {str(h).strip().lower() for h in (rules.get("allowed_external_hosts") or []) if str(h).strip()}
    if allowed_hosts:
        for n in nodes:
            if n.get("type") == "http_request":
                url = str((n.get("config") or {}).get("url") or "")
                m = re.match(r"^https?://([^/:]+)", url, re.I)
                if m and m.group(1).lower() not in allowed_hosts:
                    _add(
                        "allowed_external_hosts",
                        n["id"],
                        f"Policy violation: HTTP host '{m.group(1)}' is not in policies.toml allowed_external_hosts.",
                        f"Use an allowlisted host ({sorted(allowed_hosts)}) or record a time-bound policy exception.",
                    )

    # Policy 5: Public webhook requires justification note
    if rules.get("public_webhook_requires_justification", False):
        for n in nodes:
            if n.get("type") == "webhook_trigger":
                cfg = n.get("config") or {}
                if bool(cfg.get("public", False)) and not str(cfg.get("public_justification") or (workflow.get("settings") or {}).get("public_justification") or "").strip():
                    _add(
                        "public_webhook_requires_justification",
                        n["id"],
                        f"Policy violation: public webhook '{n.get('name') or n['id']}' requires a justification note.",
                        "Set a webhook_secret, or add settings.public_justification explaining why unauthenticated access is required.",
                    )

    return violations
