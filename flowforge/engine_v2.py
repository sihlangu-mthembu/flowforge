"""E10 (Concurrent Batch Loop Regions) & E11 (Parallel Map sub-workflow per item)."""

from __future__ import annotations

import asyncio
import time
from typing import Any

PARALLEL_MAP_NODE_SPEC: dict[str, Any] = {
    "type": "parallel_map",
    "label": "Parallel Map (Sub-Workflow)",
    "category": "Logic",
    "color": "#6366f1",
    "icon": "⇉",
    "inputs": ["main"],
    "outputs": ["main", "error"],
    "description": "Run a target sub-workflow once per item concurrently with per-item retries, timeout, and partial-failure collection.",
    "fields": [
        {"name": "workflow_id", "label": "Target sub-workflow ID", "kind": "text", "default": ""},
        {"name": "concurrency", "label": "Max items in flight (1-32)", "kind": "number", "default": 4},
        {"name": "item_timeout_s", "label": "Per-item timeout (seconds)", "kind": "number", "default": 30},
        {"name": "item_retries", "label": "Per-item retries (0-5)", "kind": "number", "default": 0},
        {"name": "fail_fast", "label": "Fail whole batch on first item error", "kind": "boolean", "default": False},
    ],
}


def _extract_terminal_items(child_wf: dict[str, Any], child_res: dict[str, Any]) -> list[dict[str, Any]]:
    nres = child_res.get("node_results") or {}
    edges = child_wf.get("edges") or []
    srcs = {e.get("source") for e in edges if e.get("source")}
    executed = [
        (nid, r)
        for nid, r in nres.items()
        if isinstance(r, dict) and r.get("status") in ("success", "pinned", "handled_error")
    ]
    terms = [(nid, r) for nid, r in executed if nid not in srcs] or executed
    terms.sort(key=lambda pair: float(pair[1].get("finished_offset_ms") or 0.0))
    for _nid, rec in reversed(terms):
        flat = [it for plist in (rec.get("outputs") or {}).values() for it in plist]
        if flat:
            return flat
    return []


async def execute_concurrent_batch_loop(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    secrets: dict[str, str],
    *,
    store: Any = None,
    depth: int = 0,
    simulate: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    """E10: Split items into batches and execute optional loop-body sub-workflow concurrently in exact order."""
    cfg = node.get("config") or {}
    batch_size = max(1, min(int(cfg.get("batch_size") or 50), 1000))
    max_batches = max(1, min(int(cfg.get("max_batches") or 1000), 5000))
    concurrency = max(1, min(int(cfg.get("concurrency") or 4), 32))
    delay_ms = max(0.0, min(float(cfg.get("delay_ms") or 0.0), 10000.0))
    body_wf_id = str(cfg.get("sub_workflow_id") or "").strip()

    raw_batches = [items[i : i + batch_size] for i in range(0, len(items), batch_size)][:max_batches]
    if not raw_batches:
        return {"main": []}

    child_wf = None
    if body_wf_id:
        if store is None:
            raise RuntimeError("Loop body sub_workflow_id requires a Store instance")
        if depth >= 5:
            raise RecursionError("Sub-workflow recursion depth limit (5) exceeded")
        child_wf = store.get_workflow(body_wf_id)
        if not child_wf:
            raise ValueError(f"Loop body sub-workflow not found: {body_wf_id}")

    sem = asyncio.Semaphore(concurrency)
    in_flight = 0
    peak_in_flight = 0

    async def _run_batch(b_idx: int, chunk: list[dict[str, Any]]) -> dict[str, Any]:
        nonlocal in_flight, peak_in_flight
        async with sem:
            in_flight += 1
            if in_flight > peak_in_flight:
                peak_in_flight = in_flight
            try:
                if delay_ms > 0 and b_idx > 0:
                    await asyncio.sleep(delay_ms / 1000.0)
                if child_wf is not None:
                    from flowforge.engine import run_workflow

                    res = await run_workflow(
                        child_wf,
                        secrets,
                        trigger_type="loop_batch",
                        trigger_payload={"batch_index": b_idx, "run_index": b_idx, "count": len(chunk), "batch": chunk},
                        store=store,
                        depth=depth + 1,
                        simulate=simulate,
                    )
                    if res["status"] != "success":
                        raise RuntimeError(f"Loop batch {b_idx} failed: {res.get('error')}")
                    term_out = _extract_terminal_items(child_wf, res)
                    return {
                        "batch_index": b_idx,
                        "run_index": b_idx,
                        "count": len(chunk),
                        "batch": chunk,
                        "result": term_out[0] if len(term_out) == 1 else term_out,
                    }
                return {"batch_index": b_idx, "run_index": b_idx, "count": len(chunk), "batch": chunk}
            finally:
                in_flight -= 1

    ordered_results = await asyncio.gather(*(_run_batch(i, ch) for i, ch in enumerate(raw_batches)))
    for rec in ordered_results:
        rec["_peak_in_flight"] = peak_in_flight
    return {"main": list(ordered_results)}


async def execute_parallel_map_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    secrets: dict[str, str],
    *,
    store: Any = None,
    depth: int = 0,
    simulate: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    """E11: Map each item through a sub-workflow concurrently with per-item retries, timeout & failure isolation."""
    cfg = node.get("config") or {}
    wf_id = str(cfg.get("workflow_id") or "").strip()
    if not wf_id:
        raise ValueError("Parallel Map requires a target workflow_id")
    if store is None:
        raise RuntimeError("Parallel Map requires a Store instance")
    if depth >= 5:
        raise RecursionError("Sub-workflow recursion depth limit (5) exceeded")
    child_wf = store.get_workflow(wf_id)
    if not child_wf:
        raise ValueError(f"Target sub-workflow not found: {wf_id}")

    concurrency = max(1, min(int(cfg.get("concurrency") or 4), 32))
    item_timeout_s = max(0.2, min(float(cfg.get("item_timeout_s") or 30.0), 300.0))
    item_retries = max(0, min(int(cfg.get("item_retries") or 0), 5))
    fail_fast = bool(cfg.get("fail_fast", False))

    from flowforge.engine import run_workflow

    sem = asyncio.Semaphore(concurrency)

    async def _map_one(idx: int, item: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
        async with sem:
            last_err = ""
            for attempt in range(item_retries + 1):
                try:
                    res = await run_workflow(
                        child_wf,
                        secrets,
                        trigger_type="parallel_map",
                        trigger_payload=item,
                        store=store,
                        depth=depth + 1,
                        run_timeout_s=item_timeout_s,
                        simulate=simulate,
                    )
                    if res["status"] == "success":
                        out_items = _extract_terminal_items(child_wf, res)
                        merged = out_items[0] if len(out_items) == 1 and isinstance(out_items[0], dict) else {"result": out_items}
                        return True, {**merged, "_map_index": idx, "_map_attempts": attempt + 1, "_map_ok": True}
                    last_err = str(res.get("error") or f"Sub-workflow ended with status '{res['status']}'")
                except Exception as exc:
                    last_err = f"{type(exc).__name__}: {exc}"
                if attempt < item_retries:
                    await asyncio.sleep(0.05 * (attempt + 1))
            return False, {"_map_index": idx, "_map_ok": False, "error": last_err, "input": item}

    results = await asyncio.gather(*(_map_one(i, it) for i, it in enumerate(items)))
    ok_items: list[dict[str, Any]] = []
    err_items: list[dict[str, Any]] = []
    for ok, rec in results:
        if ok:
            ok_items.append(rec)
        else:
            err_items.append(rec)
            if fail_fast:
                raise RuntimeError(f"Parallel Map failed on item {rec['_map_index']}: {rec['error']}")
    return {"main": ok_items, "error": err_items}
