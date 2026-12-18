"""Per-node async DAG engine with pause/resume (E5), retry-from-node (E6), futures, semaphore & cancellation."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from flowforge.nodes import NODE_BY_TYPE, PauseExecution, execute_node

TRIGGER_TYPES = {
    "manual_trigger",
    "webhook_trigger",
    "schedule_trigger",
    "folder_watcher",
    "imap_trigger",
    "ms_graph_mail_trigger",
    "form_trigger",
    "chat_trigger",
    "sql_poll_trigger",
}
EventCallback = Callable[[dict[str, Any]], Awaitable[None]]

DEFAULT_NODE_CONCURRENCY = 8


def _validate_acyclic(nodes: list[dict[str, Any]], edges: list[dict[str, Any]]) -> None:
    """Reject graphs containing cycles via Kahn's algorithm."""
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
    seen = 0
    while ready:
        cur = ready.pop()
        seen += 1
        for dst in adj[cur]:
            indeg[dst] -= 1
            if indeg[dst] == 0:
                ready.append(dst)

    if seen != len(ids):
        raise ValueError("Workflow contains a cycle; DAG execution requires an acyclic graph.")


def get_descendants(start_id: str, edges: list[dict[str, Any]]) -> set[str]:
    """Return all transitive downstream node IDs reachable from start_id."""
    adj: dict[str, list[str]] = defaultdict(list)
    for e in edges:
        src, dst = e.get("source"), e.get("target")
        if src and dst:
            adj[src].append(dst)
    visited: set[str] = set()
    stack = list(adj.get(start_id, []))
    while stack:
        cur = stack.pop()
        if cur not in visited:
            visited.add(cur)
            stack.extend(adj.get(cur, []))
    return visited


def _node_opt(node: dict[str, Any], key: str, default: Any = None) -> Any:
    settings = node.get("settings") or {}
    if key in settings and settings[key] is not None and settings[key] != "":
        return settings[key]
    cfg = node.get("config") or {}
    if key in cfg and cfg[key] is not None and cfg[key] != "":
        return cfg[key]
    return default


_UNTRUSTED_APPROVAL_KEYS = {"approved_agent_plan"}


def _strip_untrusted_approval_fields(obj: Any) -> Any:
    """Strip any user-supplied approved_agent_plan keys at the engine boundary."""
    if isinstance(obj, dict):
        return {k: _strip_untrusted_approval_fields(v) for k, v in obj.items() if k not in _UNTRUSTED_APPROVAL_KEYS}
    if isinstance(obj, list):
        return [_strip_untrusted_approval_fields(v) for v in obj]
    return obj


async def run_workflow(
    workflow: dict[str, Any],
    secrets: dict[str, str],
    trigger_type: str = "manual",
    trigger_payload: dict[str, Any] | None = None,
    store: Any = None,
    depth: int = 0,
    on_event: EventCallback | None = None,
    *,
    execution_id: str | None = None,
    max_node_concurrency: int = DEFAULT_NODE_CONCURRENCY,
    webhook_response_cb: Callable[[dict[str, Any]], None] | None = None,
    run_timeout_s: float | None = None,
    resume_state: dict[str, Any] | None = None,
    retry_from_node_id: str | None = None,
    prior_node_results: dict[str, dict[str, Any]] | None = None,
    simulate: bool = False,
    now_override: datetime | str | None = None,
    env_override: str | None = None,
    approved_plan_token: str | None = None,
) -> dict[str, Any]:
    """Execute a DAG via per-node async futures, supporting E5 pause/resume, E6 retry, E15 backfill, E16 $vars & cost budgets."""
    ex_id = str(execution_id or f"ex_{uuid.uuid4().hex[:10]}")
    started_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    t0 = time.perf_counter()

    if trigger_payload is not None:
        trigger_payload = _strip_untrusted_approval_fields(trigger_payload)

    wf_settings = workflow.get("settings") or {}
    active_env = str(env_override or wf_settings.get("env") or "dev").strip().lower()
    runtime_vars = store.get_vars_map(active_env) if store is not None and hasattr(store, "get_vars_map") else {}
    max_wf_cost_usd = float(wf_settings.get("max_cost_usd") or 0.0)
    cumulative_ai_cost_usd = 0.0
    wf_ctx = {
        **workflow,
        "_runtime_vars": runtime_vars,
        "_runtime_now": now_override,
        "_runtime_env": active_env,
        "_runtime_approved_plan_token": approved_plan_token,
        "_runtime_remaining_cost_usd": max_wf_cost_usd if max_wf_cost_usd > 0 else None,
    }

    nodes: list[dict[str, Any]] = workflow.get("nodes") or []
    edges: list[dict[str, Any]] = workflow.get("edges") or []
    by_id = {n["id"]: n for n in nodes}

    _validate_acyclic(nodes, edges)

    incoming: dict[str, list[dict[str, Any]]] = defaultdict(list)
    parents: dict[str, set[str]] = defaultdict(set)
    outgoing_handles: dict[str, set[str]] = defaultdict(set)
    for e in edges:
        src, dst = e.get("source"), e.get("target")
        if src in by_id and dst in by_id:
            incoming[dst].append(e)
            parents[dst].add(src)
            outgoing_handles[src].add(e.get("sourceHandle") or "main")

    port_outputs: dict[str, dict[str, list[dict[str, Any]]]] = {}
    named_outputs: dict[str, list[dict[str, Any]]] = {}
    node_results: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    waits_created: list[dict[str, Any]] = []
    captured_wh_response: dict[str, Any] | None = None

    def _on_wh_response(spec: dict[str, Any]) -> None:
        nonlocal captured_wh_response
        captured_wh_response = spec
        if webhook_response_cb is not None:
            webhook_response_cb(spec)

    done_events: dict[str, asyncio.Event] = {nid: asyncio.Event() for nid in by_id}
    sem = asyncio.Semaphore(max(1, int(max_node_concurrency)))

    def _restore_prior(nid: str, prior_rec: dict[str, Any]) -> None:
        node = by_id[nid]
        label = node.get("name") or NODE_BY_TYPE.get(node["type"], {}).get("label", node["type"])
        outs = prior_rec.get("outputs") or {}
        flat = [it for plist in outs.values() for it in plist]
        port_outputs[nid] = outs
        named_outputs[label] = flat
        named_outputs[nid] = flat
        node_results[nid] = {**prior_rec, "reused": True}
        done_events[nid].set()

    # E5: Hydrate completed upstream nodes + resumed wait node
    if resume_state:
        r_nid = resume_state["resume_node_id"]
        desc = get_descendants(r_nid, edges)
        prior_map = resume_state.get("prior_node_results") or {}
        for nid in by_id:
            if nid != r_nid and nid not in desc and nid in prior_map:
                _restore_prior(nid, prior_map[nid])
        if r_nid in by_id:
            r_node = by_id[r_nid]
            r_label = r_node.get("name") or NODE_BY_TYPE.get(r_node["type"], {}).get("label", r_node["type"])
            r_outs = resume_state.get("resume_outputs") or {"main": [{}]}
            flat = [it for plist in r_outs.values() for it in plist]
            port_outputs[r_nid] = r_outs
            named_outputs[r_label] = flat
            named_outputs[r_nid] = flat
            node_results[r_nid] = {
                "node_id": r_nid,
                "name": r_label,
                "type": r_node["type"],
                "status": "success",
                "attempts": 1,
                "duration_ms": 0.0,
                "finished_offset_ms": 0.0,
                "input_count": len(flat),
                "output_count": len(flat),
                "outputs": r_outs,
                "resumed": True,
                "resume_meta": resume_state.get("resume_meta") or {},
                "error": None,
            }
            done_events[r_nid].set()

    # E6: Retry from a specific failed node (reuse everything outside retry_from + its descendants)
    elif retry_from_node_id and prior_node_results:
        if retry_from_node_id not in by_id:
            raise ValueError(f"Retry node not found in workflow: {retry_from_node_id}")
        rerun_set = {retry_from_node_id} | get_descendants(retry_from_node_id, edges)
        for nid in by_id:
            if nid not in rerun_set and nid in prior_node_results:
                _restore_prior(nid, prior_node_results[nid])

    async def _emit(ev: dict[str, Any]) -> None:
        if on_event is not None:
            await on_event(ev)

    async def _exec_with_settings(
        node: dict[str, Any],
        in_items: list[dict[str, Any]],
        is_trigger: bool,
    ) -> dict[str, list[dict[str, Any]]]:
        run_mode = str(_node_opt(node, "run_mode", "all_items"))
        execute_once = bool(_node_opt(node, "execute_once", False))
        timeout_raw = _node_opt(node, "timeout_s", None)
        node_timeout = float(timeout_raw) if timeout_raw is not None and float(timeout_raw) > 0 else None

        async def _call(batch: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
            safe_batch = [_strip_untrusted_approval_fields(it) if isinstance(it, dict) else it for it in batch]
            if max_wf_cost_usd > 0:
                wf_ctx["_runtime_remaining_cost_usd"] = max(0.0, round(max_wf_cost_usd - cumulative_ai_cost_usd, 6))
            coro = execute_node(
                node,
                safe_batch,
                named_outputs,
                secrets,
                trigger_payload=trigger_payload if is_trigger else None,
                store=store,
                depth=depth,
                workflow=wf_ctx,
                execution_id=ex_id,
                webhook_response_cb=_on_wh_response,
                simulate=simulate,
            )
            if node_timeout is not None and node["type"] != "code_python":
                return await asyncio.wait_for(coro, timeout=node_timeout)
            return await coro

        if execute_once and len(in_items) > 1:
            return await _call([in_items[0]])
        if run_mode == "each_item" and not is_trigger and len(in_items) > 1:
            merged: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for single in in_items:
                part = await _call([single])
                for port_name, port_items in part.items():
                    merged[port_name].extend(port_items)
            return dict(merged)
        return await _call(in_items)

    async def _run_one(nid: str) -> None:
        try:
            if parents[nid]:
                await asyncio.gather(*(done_events[p].wait() for p in parents[nid]))

            node = by_id[nid]
            ntype = node["type"]
            label = node.get("name") or NODE_BY_TYPE.get(ntype, {}).get("label", ntype)
            is_trigger = ntype in TRIGGER_TYPES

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
                        "duration_ms": 0.0,
                        "finished_offset_ms": round((time.perf_counter() - t0) * 1000, 1),
                        "input_count": 0,
                        "output_count": 0,
                        "outputs": {},
                        "error": None,
                    }
                    node_results[nid] = rec
                    port_outputs[nid] = {}
                    await _emit({"event": "node_done", "result": rec})
                    return

            pinned = node.get("pinned_output")
            if pinned is not None:
                pinned_ports = (
                    pinned
                    if isinstance(pinned, dict) and all(isinstance(v, list) for v in pinned.values())
                    else {"main": pinned if isinstance(pinned, list) else [pinned]}
                )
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
                    "finished_offset_ms": round((time.perf_counter() - t0) * 1000, 1),
                    "input_count": 0 if is_trigger else len(in_items),
                    "output_count": len(flat),
                    "outputs": pinned_ports,
                    "error": None,
                }
                node_results[nid] = rec
                await _emit({"event": "node_done", "result": rec})
                return

            async with sem:
                await _emit({"event": "node_start", "node_id": nid, "name": label})

                nt0 = time.perf_counter()
                max_retries = min(max(int(_node_opt(node, "retries", 0) or 0), 0), 5)
                retry_delay = min(max(float(_node_opt(node, "retry_delay_s", 0.5) or 0.5), 0.1), 10.0)
                continue_on_fail = bool(_node_opt(node, "continue_on_fail", False))
                always_output_data = bool(_node_opt(node, "always_output_data", False))

                attempts = 0
                last_exc: Exception | None = None
                pause_exc: PauseExecution | None = None
                outputs: dict[str, list[dict[str, Any]]] | None = None

                while attempts <= max_retries:
                    attempts += 1
                    try:
                        outputs = await _exec_with_settings(node, in_items, is_trigger)
                        last_exc = None
                        break
                    except asyncio.CancelledError:
                        raise
                    except PauseExecution as p_exc:
                        pause_exc = p_exc
                        break
                    except Exception as exc:
                        last_exc = exc
                        if attempts <= max_retries:
                            await asyncio.sleep(retry_delay * (2 ** (attempts - 1)))

                dur_ms = round((time.perf_counter() - nt0) * 1000, 1)
                fin_off = round((time.perf_counter() - t0) * 1000, 1)

                if pause_exc is not None:
                    winfo = {
                        **pause_exc.wait_info,
                        "execution_id": ex_id,
                        "workflow_id": workflow["id"],
                        "node_id": nid,
                    }
                    if store is not None:
                        store.create_wait(
                            token=winfo["token"],
                            execution_id=ex_id,
                            workflow_id=workflow["id"],
                            node_id=nid,
                            node_type=winfo["node_type"],
                            mode=winfo["mode"],
                            title=winfo.get("title", ""),
                            summary=winfo.get("summary", ""),
                            form_fields=winfo.get("form_fields", ""),
                            items=winfo.get("items") or in_items,
                            resume_at=winfo.get("resume_at"),
                            required_approvers=int(winfo.get("required_approvers") or 1),
                            started_by=str(winfo.get("started_by") or ""),
                            editable_fields=str(winfo.get("editable_fields") or ""),
                            sla_due_at=winfo.get("sla_due_at"),
                            escalate_at=winfo.get("escalate_at"),
                            escalate_action=str(winfo.get("escalate_action") or "none"),
                        )
                    waits_created.append(winfo)
                    port_outputs[nid] = {}
                    rec = {
                        "node_id": nid,
                        "name": label,
                        "type": ntype,
                        "status": "waiting",
                        "attempts": attempts,
                        "duration_ms": dur_ms,
                        "finished_offset_ms": fin_off,
                        "input_count": len(in_items),
                        "output_count": 0,
                        "outputs": {},
                        "wait": {k: v for k, v in winfo.items() if k != "items"},
                        "error": None,
                    }
                    node_results[nid] = rec
                    await _emit({"event": "node_done", "result": rec})
                    return

                if last_exc is None and outputs is not None:
                    nonlocal cumulative_ai_cost_usd
                    flat = [it for port_items in outputs.values() for it in port_items]
                    if always_output_data and not flat:
                        outputs = {"main": [{}]}
                        flat = [{}]
                    # Part 4 Model Governance: stamp model_card onto AI items & enforce per-workflow cost budget
                    node_cost = 0.0
                    for it in flat:
                        if isinstance(it, dict) and isinstance(it.get("llm_usage"), dict):
                            u = it["llm_usage"]
                            node_cost += float(u.get("cost_usd") or 0.0)
                            it.setdefault(
                                "model_card",
                                {
                                    "provider": u.get("provider") or "",
                                    "model": u.get("model") or it.get("model_used") or "",
                                    "total_tokens": int(u.get("total_tokens") or 0),
                                    "cost_usd": round(float(u.get("cost_usd") or 0.0), 6),
                                },
                            )
                    cumulative_ai_cost_usd = round(cumulative_ai_cost_usd + node_cost, 6)
                    if max_wf_cost_usd > 0:
                        wf_ctx["_runtime_remaining_cost_usd"] = max(0.0, round(max_wf_cost_usd - cumulative_ai_cost_usd, 6))
                    if max_wf_cost_usd > 0 and cumulative_ai_cost_usd > max_wf_cost_usd:
                        budget_err = f"CostBudgetExceeded: workflow cumulative AI cost (${cumulative_ai_cost_usd:.6f}) exceeded max_cost_usd (${max_wf_cost_usd:.6f})"
                        errors.append(f"{label}: {budget_err}")
                        port_outputs[nid] = {}
                        rec = {
                            "node_id": nid,
                            "name": label,
                            "type": ntype,
                            "status": "error",
                            "attempts": attempts,
                            "duration_ms": dur_ms,
                            "finished_offset_ms": fin_off,
                            "input_count": 0 if is_trigger else len(in_items),
                            "output_count": 0,
                            "outputs": {},
                            "error": budget_err,
                        }
                        node_results[nid] = rec
                        await _emit({"event": "node_done", "result": rec})
                        return
                    port_outputs[nid] = outputs
                    named_outputs[label] = flat
                    named_outputs[nid] = flat
                    rec = {
                        "node_id": nid,
                        "name": label,
                        "type": ntype,
                        "status": "success",
                        "attempts": attempts,
                        "duration_ms": dur_ms,
                        "finished_offset_ms": fin_off,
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
                            "finished_offset_ms": fin_off,
                            "input_count": 0 if is_trigger else len(in_items),
                            "output_count": len(err_items),
                            "outputs": {"error": err_items},
                            "error": err_msg,
                        }
                    elif continue_on_fail:
                        err_items = [{"error": err_msg, "node": label, "node_id": nid, "input": it} for it in in_items]
                        port_outputs[nid] = {"main": err_items}
                        named_outputs[label] = err_items
                        named_outputs[nid] = err_items
                        rec = {
                            "node_id": nid,
                            "name": label,
                            "type": ntype,
                            "status": "handled_error",
                            "attempts": attempts,
                            "duration_ms": dur_ms,
                            "finished_offset_ms": fin_off,
                            "input_count": 0 if is_trigger else len(in_items),
                            "output_count": len(err_items),
                            "outputs": {"main": err_items},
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
                            "finished_offset_ms": fin_off,
                            "input_count": 0 if is_trigger else len(in_items),
                            "output_count": 0,
                            "outputs": {},
                            "error": err_msg,
                        }
                    node_results[nid] = rec
                    await _emit({"event": "node_done", "result": rec})
        finally:
            done_events[nid].set()

    pending_ids = [nid for nid in by_id if not done_events[nid].is_set()]
    tasks = [asyncio.create_task(_run_one(nid)) for nid in pending_ids]
    status = "success"
    err_summary: str | None = None
    try:
        if run_timeout_s is not None and run_timeout_s > 0:
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=run_timeout_s)
        else:
            await asyncio.gather(*tasks)
        if errors:
            status = "error"
            err_summary = "; ".join(errors)
        elif waits_created:
            status = "waiting"
    except asyncio.TimeoutError:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        status = "error"
        err_summary = f"Workflow timed out after {run_timeout_s:g}s"
    except asyncio.CancelledError:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        status = "cancelled"
        err_summary = "Execution stopped by user"

    finished_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    total_ms = round((time.perf_counter() - t0) * 1000, 1)
    result: dict[str, Any] = {
        "id": ex_id,
        "workflow_id": workflow["id"],
        "workflow_name": workflow.get("name", "Untitled"),
        "trigger_type": trigger_type,
        "trigger_payload": trigger_payload,
        "simulated": simulate,
        "status": status,
        "error": err_summary,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_ms": total_ms,
        "node_results": node_results,
    }
    if captured_wh_response is not None:
        result["webhook_response"] = captured_wh_response
    if waits_created:
        result["waits"] = [{k: v for k, v in w.items() if k != "items"} for w in waits_created]
    await _emit({"event": "run_done", "execution": result})
    return result


async def maybe_trigger_error_workflow(
    store: Any,
    workflow: dict[str, Any],
    execution: dict[str, Any],
) -> dict[str, Any] | None:
    """E6: If a run failed and the workflow declares settings.error_workflow_id, trigger it."""
    if store is None or execution.get("status") != "error":
        return None
    if execution.get("trigger_type") == "error_workflow":
        return None
    err_wf_id = str((workflow.get("settings") or {}).get("error_workflow_id") or "").strip()
    if not err_wf_id or err_wf_id == workflow.get("id"):
        return None
    err_wf = store.get_workflow(err_wf_id)
    if not err_wf:
        return None

    failed_node_rec = next(
        (r for r in (execution.get("node_results") or {}).values() if r.get("status") == "error"),
        None,
    )
    payload = {
        "failed_workflow_id": workflow["id"],
        "failed_workflow_name": workflow.get("name", "Untitled"),
        "execution_id": execution.get("id", ""),
        "error": execution.get("error") or "Unknown error",
        "failed_node": failed_node_rec.get("name", "") if failed_node_rec else "",
        "failed_node_id": failed_node_rec.get("node_id", "") if failed_node_rec else "",
        "started_at": execution.get("started_at", ""),
        "finished_at": execution.get("finished_at", ""),
    }
    rec = await run_workflow(
        err_wf,
        store.get_secrets_map(),
        trigger_type="error_workflow",
        trigger_payload=payload,
        store=store,
    )
    return store.save_execution(rec)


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
            workflow=workflow,
            execution_id="single_node_test",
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
    except PauseExecution as pause_exc:
        return {
            "node_id": node_id,
            "name": label,
            "type": ntype,
            "status": "waiting",
            "attempts": 1,
            "duration_ms": round((time.perf_counter() - t0) * 1000, 1),
            "input_count": len(in_items),
            "output_count": 0,
            "outputs": {},
            "wait": {k: v for k, v in pause_exc.wait_info.items() if k != "items"},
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
