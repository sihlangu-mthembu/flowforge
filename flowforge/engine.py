"""DAG workflow execution engine with branching, timing, and per-node telemetry."""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Any

from flowforge.nodes import NODE_BY_TYPE, execute_node

TRIGGER_TYPES = {"manual_trigger", "webhook_trigger", "schedule_trigger"}


def _topological_order(nodes: list[dict[str, Any]], edges: list[dict[str, Any]]) -> list[str]:
    ids = [n["id"] for n in nodes]
    id_set = set(ids)
    indeg: dict[str, int] = {nid: 0 for nid in ids}
    adj: dict[str, list[str]] = defaultdict(list)

    for e in edges:
        src, dst = e.get("source"), e.get("target")
        if src in id_set and dst in id_set:
            adj[src].append(dst)
            indeg[dst] += 1

    q = deque([nid for nid in ids if indeg[nid] == 0])
    order: list[str] = []
    while q:
        nid = q.popleft()
        order.append(nid)
        for nxt in adj[nid]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                q.append(nxt)

    if len(order) != len(ids):
        raise ValueError("Workflow contains a cycle; DAG execution requires an acyclic graph.")
    return order


async def run_workflow(
    workflow: dict[str, Any],
    secrets: dict[str, str],
    trigger_type: str = "manual",
    trigger_payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Execute a workflow graph and return a full execution record."""
    started_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    t0 = time.perf_counter()

    nodes: list[dict[str, Any]] = workflow.get("nodes") or []
    edges: list[dict[str, Any]] = workflow.get("edges") or []
    by_id = {n["id"]: n for n in nodes}

    incoming: dict[str, list[dict[str, Any]]] = defaultdict(list)
    outgoing: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for e in edges:
        if e.get("source") in by_id and e.get("target") in by_id:
            incoming[e["target"]].append(e)
            outgoing[e["source"]].append(e)

    order = _topological_order(nodes, edges)

    # Track outputs per node_id -> {port: [items]} and by node label for $node["Name"]
    port_outputs: dict[str, dict[str, list[dict[str, Any]]]] = {}
    named_outputs: dict[str, list[dict[str, Any]]] = {}
    node_results: dict[str, dict[str, Any]] = {}
    overall_status = "success"
    overall_error: str | None = None

    for nid in order:
        node = by_id[nid]
        ntype = node["type"]
        label = node.get("name") or NODE_BY_TYPE.get(ntype, {}).get("label", ntype)
        is_trigger = ntype in TRIGGER_TYPES

        # Gather inputs from upstream edges matching their sourceHandle
        if is_trigger:
            in_items = [{}]
        else:
            in_items = []
            for edge in incoming[nid]:
                src_id = edge["source"]
                handle = edge.get("sourceHandle") or "main"
                src_ports = port_outputs.get(src_id, {})
                in_items.extend(src_ports.get(handle, []))

            if not in_items:
                node_results[nid] = {
                    "node_id": nid,
                    "name": label,
                    "type": ntype,
                    "status": "skipped",
                    "duration_ms": 0,
                    "input_count": 0,
                    "output_count": 0,
                    "outputs": {},
                    "error": None,
                }
                port_outputs[nid] = {}
                continue

        nt0 = time.perf_counter()
        cfg = node.get("config") or {}
        max_retries = min(max(int(cfg.get("retries") or 0), 0), 5)
        retry_delay = min(max(float(cfg.get("retry_delay_s") or 0.5), 0.1), 10.0)
        attempts = 0
        last_exc: Exception | None = None
        outputs: dict[str, list[dict[str, Any]]] | None = None

        while attempts <= max_retries:
            attempts += 1
            try:
                outputs = await execute_node(
                    node,
                    in_items,
                    named_outputs,
                    secrets,
                    trigger_payload=trigger_payload if is_trigger else None,
                )
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                if attempts <= max_retries:
                    await asyncio.sleep(retry_delay * (2 ** (attempts - 1)))

        dur_ms = round((time.perf_counter() - nt0) * 1000, 1)
        if last_exc is None and outputs is not None:
            port_outputs[nid] = outputs
            flat = [it for port_items in outputs.values() for it in port_items]
            named_outputs[label] = flat
            named_outputs[nid] = flat
            node_results[nid] = {
                "node_id": nid,
                "name": label,
                "type": ntype,
                "status": "success",
                "attempts": attempts,
                "duration_ms": dur_ms,
                "input_count": 0 if is_trigger else len(in_items),
                "output_count": len(flat),
                "outputs": outputs,
                "error": None,
            }
        else:
            overall_status = "error"
            overall_error = f"{label}: {type(last_exc).__name__}: {last_exc}"
            port_outputs[nid] = {}
            node_results[nid] = {
                "node_id": nid,
                "name": label,
                "type": ntype,
                "status": "error",
                "attempts": attempts,
                "duration_ms": dur_ms,
                "input_count": 0 if is_trigger else len(in_items),
                "output_count": 0,
                "outputs": {},
                "error": f"{type(last_exc).__name__}: {last_exc}",
            }

    finished_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    total_ms = round((time.perf_counter() - t0) * 1000, 1)
    return {
        "workflow_id": workflow["id"],
        "workflow_name": workflow.get("name", "Untitled"),
        "trigger_type": trigger_type,
        "status": overall_status,
        "error": overall_error,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_ms": total_ms,
        "node_results": node_results,
    }
