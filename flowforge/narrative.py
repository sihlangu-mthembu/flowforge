"""Deterministic plain-English run narrative built purely from the execution record (no AI)."""

from __future__ import annotations

from typing import Any


def build_run_narrative(execution: dict[str, Any]) -> str:
    """Turn a FlowForge execution record into an auditable plain-English story."""
    wf_name = execution.get("workflow_name") or execution.get("workflow_id") or "Workflow"
    ex_id = execution.get("id") or "run"
    trig = execution.get("trigger_type") or "manual"
    status = execution.get("status") or "unknown"
    dur = execution.get("duration_ms") or 0
    sim_tag = " [SIMULATE MODE — no real side effects executed]" if execution.get("simulated") else ""

    lines = [
        f"Run {ex_id} of '{wf_name}' started via {trig} trigger{sim_tag} and finished with status '{status}' in {dur} ms."
    ]
    if execution.get("trigger_payload"):
        tp = execution["trigger_payload"]
        if isinstance(tp, dict):
            keys = ", ".join(sorted(str(k) for k in tp.keys())[:8])
            lines.append(f"Trigger input carried fields: {keys}.")

    node_results = execution.get("node_results") or {}
    ordered = sorted(
        (rec for rec in node_results.values() if isinstance(rec, dict)),
        key=lambda r: float(r.get("finished_offset_ms") or 0.0),
    )

    for rec in ordered:
        nname = rec.get("name") or rec.get("node_id") or "Node"
        ntype = rec.get("type") or ""
        nst = rec.get("status") or "unknown"
        if nst == "skipped":
            continue

        outputs = rec.get("outputs") or {}
        active_ports = [f"{p} ({len(items)} item{'s' if len(items) != 1 else ''})" for p, items in outputs.items() if items]
        port_desc = ", ".join(active_ports) if active_ports else "0 items"

        if nst == "waiting":
            lines.append(f"- Step '{nname}' ({ntype}) paused execution waiting for human approval or external resume.")
            continue
        if nst == "error":
            lines.append(f"- Step '{nname}' ({ntype}) FAILED: {rec.get('error') or 'unknown error'}.")
            continue
        if nst == "handled_error":
            lines.append(f"- Step '{nname}' ({ntype}) errored ({rec.get('error')}) and routed safely to {port_desc}.")
            continue

        # Highlight approvals, simulations, and verification reasons
        extras: list[str] = []
        rmeta = rec.get("resume_meta")
        if isinstance(rmeta, dict) and rmeta.get("decision"):
            who = rmeta.get("approver") or "Reviewer"
            comment = rmeta.get("comment") or ""
            extras.append(f"decision={rmeta['decision']} by {who}" + (f" (\"{comment}\")" if comment else ""))

        first_items = [it for plist in outputs.values() for it in plist if isinstance(it, dict)]
        if first_items:
            it0 = first_items[0]
            if it0.get("simulated"):
                extras.append(f"simulated: {it0.get('would_do', 'dry-run')}")
            if it0.get("check_reasons"):
                extras.append(f"check reasons: {'; '.join(str(r) for r in it0['check_reasons'][:3])}")
            if it0.get("citation_errors"):
                extras.append(f"citation issues: {'; '.join(str(r) for r in it0['citation_errors'][:3])}")
            if it0.get("breach_reason"):
                extras.append(f"reason: {it0['breach_reason']}")

        extra_txt = f" — {'; '.join(extras)}" if extras else ""
        lines.append(f"- Step '{nname}' ({ntype}) [{nst}] emitted {port_desc}{extra_txt}.")

    if execution.get("error"):
        lines.append(f"Run error summary: {execution['error']}")

    return "\n".join(lines)
