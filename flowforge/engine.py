"""Parallel DAG execution engine with live SSE events, error ports, pinning, and retries."""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from flowforge.nodes import NODE_BY_TYPE, execute_node

TRIGGER_TYPES = {"manual_trigger", "webhook_trigger", "schedule_trigger"}
EventCallback = Callable[[dict[str, Any]], Awaitable[None]]


def _topological_waves(nodes: list[dict[str, Any]], edges: list[dict[str, Any]]) -> list[list[str]]:
    """Group nodes into topological levels so independent branches execute concurrently."""
    ids = [n["id"] for n in nodes]
    id_set = set(ids)
    indeg: dict[str, int] = {nid: 0 for nid in ids}
    adj: dict[str, list[str]] = defaultdict(list)

    for e in edges:
        src, dst = e.get("source"), e.get("target")
        if src in id_set and dst in id_set:
            adj[src].append(dst)
            indeg[dst] += 1

    ready = [nid for nid in ids if indeg[nid] == 0]
    waves: list[list[str]] = []
    seen = 0
    while ready:
        waves.append(ready)
        seen += len(ready)
        nxt_ready: list[str] = []
        for nid in ready:
            for dst in adj[nid]:
                indeg[dst] -= 1
                if indeg[dst] == 0:
                    nxt_ready.append(dst)
        ready = nxt_ready

    if seen != len(ids):
        raise ValueError("Workflow contains a cycle; DAG execution requires an acyclic graph.")
    return waves


async def run_workflow(
    workflow: dict[str, Any],
    secrets: dict[str, str],
    trigger_type: str = "manual",
    trigger_payload: dict[str, Any] | None = None,
    store: Any = None,
    depth: int = 0,
    on_event: EventCallback | None = None,
) -> dict[str, Any]:
    """Execute a workflow graph wave-by-wave (parallel branches) and return full telemetry."""
    started_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    t0 = time.perf_counter()

    nodes: list[dict[str, Any]] = workflow.get("nodes") or []
    edges: list[dict[str, Any]] = workflow.get("edges") or []
    by_id = {n["id"]: n for n in nodes}

    incoming: dict[str, list[dict[str, Any]]] = defaultdict(list)
    outgoing_handles: dict[str, set[str]] = defaultdict(set)
    for e in edges:
        if e.get("source") in by_id and e.get("target") in by_id:
            incoming[e["target"]].append(e)
            outgoing_handles[e["source"]].add(e.get("sourceHandle") or "main")

    waves = _topological_waves(nodes, edges)

    port_outputs: dict[str, dict[str, list[dict[str, Any]]]] = {}
    named_outputs: dict[str, list[dict[str, Any]]] = {}
    node_results: dict[str, dict[str, Any]] = {}
    errors: list[str] = []

    async def _emit(ev: dict[str, Any]) -> None:
        if on_event is not None:
            await on_event(ev)

    async def _run_one(nid: str) -> None:
        node = by_id[nid]
        ntype = node["type"]
        label = node.get("name") or NODE_BY_TYPE.get(ntype, {}).get("label", ntype)
        is_trigger = ntype in TRIGGER_TYPES

        # Gather incoming items
        if is_trigger:
            in_items = [{}]
        else:
            in_items = []
            for edge in incoming[nid]:
                src_id = edge["source"]
                handle = edge.get("sourceHandle") or "main"
                in_items.extend(port_outputs.get(src_id, {}).get(handle, []))

            if not in_items:
                rec = {
                    "node_id": nid,
                    "name": label,
                    "type": ntype,
                    "status": "skipped",
                    "attempts": 0,
                    "duration_ms": 0,
                    "input_count": 0,
                    "output_count": 0,
                    "outputs": {},
                    "error": None,
                }
                node_results[nid] = rec
                port_outputs[nid] = {}
                await _emit({"event": "node_done", "result": rec})
                return

        # Pinned output short-circuit (zero external calls!)
        pinned = node.get("pinned_output")
        if pinned is not None:
            pinned_ports = pinned if isinstance(pinned, dict) and all(isinstance(v, list) for v in pinned.values()) else {"main": pinned if isinstance(pinned, list) else [pinned]}
            flat = [it for plist in pinned_ports.values() for it in plist]
            port_outputs[nid] = pinned_ports
            named_outputs[label] = flat
            named_outputs[nid] = flat
            rec = {
                "node_id": nid,
                "name": label,
                "type": ntype,
                "status": "pinned",
                "attempts": 0,
                "duration_ms": 0.0,
                "input_count": 0 if is_trigger else len(in_items),
                "output_count": len(flat),
                "outputs": pinned_ports,
                "error": None,
            }
            node_results[nid] = rec
            await _emit({"event": "node_done", "result": rec})
            return

        await _emit({"event": "node_start", "node_id": nid, "name": label})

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
                    store=store,
                    depth=depth,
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
            rec = {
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
            node_results[nid] = rec
            await _emit({"event": "node_done", "result": rec})
        else:
            err_msg = f"{type(last_exc).__name__}: {last_exc}"
            has_error_edge = "error" in outgoing_handles.get(nid, set())
            if has_error_edge:
                err_items = [{"error": err_msg, "node": label, "node_id": nid, "input": it} for it in in_items]
                port_outputs[nid] = {"error": err_items}
                named_outputs[label] = err_items
                named_outputs[nid] = err_items
                rec = {
                    "node_id": nid,
                    "name": label,
                    "type": ntype,
                    "status": "handled_error",
                    "attempts": attempts,
                    "duration_ms": dur_ms,
                    "input_count": 0 if is_trigger else len(in_items),
                    "output_count": len(err_items),
                    "outputs": {"error": err_items},
                    "error": err_msg,
                }
            else:
                errors.append(f"{label}: {err_msg}")
                port_outputs[nid] = {}
                rec = {
                    "node_id": nid,
                    "name": label,
                    "type": ntype,
                    "status": "error",
                    "attempts": attempts,
                    "duration_ms": dur_ms,
                    "input_count": 0 if is_trigger else len(in_items),
                    "output_count": 0,
                    "outputs": {},
                    "error": err_msg,
                }
            node_results[nid] = rec
            await _emit({"event": "node_done", "result": rec})

    for wave in waves:
        await asyncio.gather(*(_run_one(nid) for nid in wave))

    finished_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    total_ms = round((time.perf_counter() - t0) * 1000, 1)
    result = {
        "workflow_id": workflow["id"],
        "workflow_name": workflow.get("name", "Untitled"),
        "trigger_type": trigger_type,
        "status": "error" if errors else "success",
        "error": "; ".join(errors) if errors else None,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_ms": total_ms,
        "node_results": node_results,
    }
    await _emit({"event": "run_done", "execution": result})
    return result


async def run_single_node(
    workflow: dict[str, Any],
    node_id: str,
    secrets: dict[str, str],
    input_items: list[dict[str, Any]] | None = None,
    prior_node_outputs: dict[str, list[dict[str, Any]]] | None = None,
    store: Any = None,
) -> dict[str, Any]:
    """Execute just one node for rapid testing during workflow authoring."""
    nodes = workflow.get("nodes") or []
    node = next((n for n in nodes if n["id"] == node_id), None)
    if not node:
        raise ValueError(f"Node not found: {node_id}")
    ntype = node["type"]
    label = node.get("name") or NODE_BY_TYPE.get(ntype, {}).get("label", ntype)
    in_items = input_items if input_items else [{}]
    t0 = time.perf_counter()
    try:
        outputs = await execute_node(
            node,
            in_items,
            prior_node_outputs or {},
            secrets,
            store=store,
        )
        flat = [it for plist in outputs.values() for it in plist]
        return {
            "node_id": node_id,
            "name": label,
            "type": ntype,
            "status": "success",
            "attempts": 1,
            "duration_ms": round((time.perf_counter() - t0) * 1000, 1),
            "input_count": len(in_items),
            "output_count": len(flat),
            "outputs": outputs,
            "error": None,
        }
    except Exception as exc:
        return {
            "node_id": node_id,
            "name": label,
            "type": ntype,
            "status": "error",
            "attempts": 1,
            "duration_ms": round((time.perf_counter() - t0) * 1000, 1),
            "input_count": len(in_items),
            "output_count": 0,
            "outputs": {},
            "error": f"{type(exc).__name__}: {exc}",
        }
