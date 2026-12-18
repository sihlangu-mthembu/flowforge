"""Part 4: Auditor Evidence Pack — one self-contained .zip archive per run with SHA-256 manifest."""

from __future__ import annotations

import hashlib
import io
import json
import zipfile
from datetime import datetime, timezone
from typing import Any

from flowforge.narrative import build_run_narrative


def build_evidence_pack_zip(store: Any, execution_id: str) -> tuple[bytes, dict[str, Any]]:
    """Build an auditor-ready zip for `execution_id` containing I/O, approvals, audit chain proof, workflow version & narrative."""
    ex = store.get_execution(execution_id)
    if not ex:
        raise KeyError(f"Execution not found: {execution_id}")

    wf = store.get_workflow(ex["workflow_id"])
    vers = store.list_workflow_versions(ex["workflow_id"], limit=1)
    wf_version = store.get_workflow_version(ex["workflow_id"], vers[0]["version_num"]) if vers else None

    # Approvals, votes, distinct approver chain, and extraction corrections linked to this execution
    all_waits = [w for w in store.list_waits(status=None) if w["execution_id"] == execution_id]
    approvals_data = []
    approver_chain = []
    distinct_identities: list[str] = []
    for w in all_waits:
        votes = store.list_approval_votes(w["token"])
        approvals_data.append({**w, "votes": votes})
        for v in votes:
            ident_key = str(v.get("approver_id") or v.get("approver") or "")
            if ident_key and ident_key not in distinct_identities:
                distinct_identities.append(ident_key)
            approver_chain.append(
                {
                    "wait_token": w["token"],
                    "node_id": w["node_id"],
                    "approver": v.get("approver"),
                    "approver_id": v.get("approver_id") or v.get("approver"),
                    "identity_source": v.get("identity_source") or "local_os",
                    "identity_label": v.get("identity_label") or "local, not four-eyes",
                    "decision": v.get("decision"),
                    "comment": v.get("comment") or "",
                    "item_version": v.get("item_version") or "",
                    "channel": v.get("channel") or "web",
                    "approved_at": v.get("created_at"),
                }
            )
    corrections = [
        c for c in store.list_extraction_corrections(workflow_id=ex["workflow_id"], limit=500)
        if c["execution_id"] == execution_id
    ]

    # Audit hash chain verification proof
    chain_verification = store.verify_audit_chain()
    with store._conn() as conn:
        row = conn.execute("SELECT * FROM audit_chain WHERE execution_id = ?", (execution_id,)).fetchone()
        chain_entry = dict(row) if row else None

    # Terminal outputs summary
    node_results = ex.get("node_results") or {}
    terminal_outputs = {
        nid: rec.get("outputs")
        for nid, rec in node_results.items()
        if isinstance(rec, dict) and rec.get("status") not in ("skipped",)
    }
    inputs_outputs = {
        "execution_id": execution_id,
        "workflow_id": ex["workflow_id"],
        "workflow_name": ex["workflow_name"],
        "trigger_type": ex["trigger_type"],
        "trigger_payload": ex.get("trigger_payload"),
        "status": ex["status"],
        "started_at": ex["started_at"],
        "finished_at": ex["finished_at"],
        "duration_ms": ex["duration_ms"],
        "outputs_by_node": terminal_outputs,
    }
    narrative_text = build_run_narrative(ex)

    files: dict[str, bytes] = {
        "inputs_outputs.json": json.dumps(inputs_outputs, indent=2, default=str).encode("utf-8"),
        "node_results.json": json.dumps(node_results, indent=2, default=str).encode("utf-8"),
        "approvals.json": json.dumps(
            {
                "approvals": approvals_data,
                "approver_chain": approver_chain,
                "distinct_identities": distinct_identities,
                "extraction_corrections": corrections,
            },
            indent=2,
            default=str,
        ).encode("utf-8"),
        "audit_chain_verification.json": json.dumps(
            {"verification": chain_verification, "execution_chain_entry": chain_entry},
            indent=2,
            default=str,
        ).encode("utf-8"),
        "workflow_version.json": json.dumps(wf_version or wf or {}, indent=2, default=str).encode("utf-8"),
        "run_narrative.txt": (narrative_text + "\n").encode("utf-8"),
    }

    manifest = {
        "schema": "flowforge.evidence_pack.v1",
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "execution_id": execution_id,
        "workflow_id": ex["workflow_id"],
        "workflow_name": ex["workflow_name"],
        "audit_chain_valid": bool(chain_verification.get("valid")),
        "files_sha256": {fname: hashlib.sha256(content).hexdigest() for fname, content in sorted(files.items())},
    }
    files["manifest.json"] = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for fname in sorted(files.keys()):
            zf.writestr(fname, files[fname])
    return buf.getvalue(), manifest
