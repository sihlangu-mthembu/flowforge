"""A3: Native function-calling AI Agent with SQLite session memory, sub-workflow & MCP tools, budgets, and side-effect gating."""

from __future__ import annotations

import datetime
import json
import secrets as py_secrets
from typing import Any, Callable
from urllib.parse import urlparse

import httpx

from flowforge.expressions import resolve_value
from flowforge.governance import build_agent_action_plan, verify_signed_agent_plan
from flowforge.llm import call_llm_with_tools

_SIDE_EFFECT_PREFIXES = ("send_", "post_", "write_", "pay_", "delete_", "transfer_", "publish_", "create_", "update_")


def _is_side_effect_tool(tool_name: str, tool_meta: dict[str, Any]) -> bool:
    if tool_meta.get("side_effects") is True:
        return True
    low = (tool_name or "").strip().lower()
    return any(low.startswith(p) for p in _SIDE_EFFECT_PREFIXES)


async def _discover_mcp_tools(mcp_url: str) -> list[dict[str, Any]]:
    if not mcp_url:
        return []
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(mcp_url, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        resp.raise_for_status()
        body = resp.json()
        raw_tools = (body.get("result") or {}).get("tools") or []
        out = []
        for t in raw_tools:
            out.append(
                {
                    "name": t["name"],
                    "description": t.get("description") or f"MCP tool {t['name']}",
                    "parameters": t.get("inputSchema") or {"type": "object", "properties": {}},
                    "kind": "mcp",
                    "mcp_url": mcp_url,
                    "side_effects": bool(t.get("side_effects", False)),
                }
            )
        return out


async def execute_ai_agent_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    safe_eval_arithmetic: Callable[[str], int | float],
    pause_exc_cls: type[Exception],
    store: Any = None,
    depth: int = 0,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
    simulate: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    """Execute A3 native function-calling agent with SQLite memory, workflow/MCP tools, budgets & side-effect gates."""
    cfg = node.get("config") or {}
    provider = str(cfg.get("provider") or "ollama")
    model = str(cfg.get("model") or "llama3.2").strip()
    base_url = str(cfg.get("base_url") or "")
    max_steps = max(1, min(int(cfg.get("max_steps") or 5), 10))
    max_cost_usd = float(cfg.get("max_cost_usd") or 0.5)
    memory_window = max(0, min(int(cfg.get("memory_window") if cfg.get("memory_window") is not None else 10), 50))
    require_approval = bool(cfg.get("require_approval_for_side_effects", True))
    gate_mode = str(cfg.get("side_effect_gate_mode") or "pause").lower()  # "pause" or "route"
    raw_domains = str(cfg.get("allowed_domains") or "").strip()
    allowed_domains = {d.strip().lower() for d in raw_domains.split(",") if d.strip()} if raw_domains else set()

    def _res(val: Any, item: dict[str, Any], idx: int = 0, field_name: str = "") -> Any:
        return resolve_value(
            val, item, node_outputs, secrets_map, items=items, run_index=idx, workflow=workflow, execution_id=execution_id, field_name=field_name
        )

    # Assemble tool declarations
    tool_registry: dict[str, dict[str, Any]] = {
        "now": {
            "name": "now",
            "description": "Return the current UTC ISO-8601 timestamp.",
            "parameters": {"type": "object", "properties": {}},
            "kind": "builtin",
            "side_effects": False,
        },
        "python_eval": {
            "name": "python_eval",
            "description": "Evaluate a safe numeric arithmetic expression (numbers, + - * / **, round, min, max, abs, sum).",
            "parameters": {
                "type": "object",
                "properties": {"expr": {"type": "string", "description": "Arithmetic expression, e.g. '2*(3+4)'"}},
                "required": ["expr"],
            },
            "kind": "builtin",
            "side_effects": False,
        },
        "http_get": {
            "name": "http_get",
            "description": "Fetch text/JSON from an HTTP GET URL.",
            "parameters": {
                "type": "object",
                "properties": {"url": {"type": "string", "description": "Target HTTP(S) URL"}},
                "required": ["url"],
            },
            "kind": "builtin",
            "side_effects": False,
        },
    }

    # Sub-workflow tools
    raw_wf_tools = cfg.get("workflow_tools") or "[]"
    try:
        wf_tools_list = json.loads(raw_wf_tools) if isinstance(raw_wf_tools, str) and raw_wf_tools.strip() else (raw_wf_tools or [])
    except ValueError:
        wf_tools_list = []
    for wt in wf_tools_list:
        if isinstance(wt, dict) and wt.get("name") and wt.get("workflow_id"):
            tool_registry[str(wt["name"])] = {
                "name": str(wt["name"]),
                "description": str(wt.get("description") or f"Invoke FlowForge workflow {wt['workflow_id']}"),
                "parameters": wt.get("parameters") or {"type": "object", "properties": {"payload": {"type": "object"}}},
                "kind": "workflow",
                "workflow_id": str(wt["workflow_id"]),
                "side_effects": bool(wt.get("side_effects", False)),
            }

    # Optional MCP server tool discovery
    mcp_url = str(cfg.get("mcp_server_url") or "").strip()
    if mcp_url:
        for mt in await _discover_mcp_tools(mcp_url):
            tool_registry[mt["name"]] = mt

    tool_schemas = [
        {"name": t["name"], "description": t["description"], "parameters": t["parameters"]}
        for t in tool_registry.values()
    ]

    system_prompt = str(
        cfg.get("system_prompt")
        or "You are a FlowForge AI Agent. Use the provided function tools when needed, then return a clear, concise final answer."
    )

    main_out: list[dict[str, Any]] = []
    approval_out: list[dict[str, Any]] = []

    for idx, item in enumerate(items):
        api_key = str(_res(cfg.get("api_key", ""), item, idx, "api_key")).strip()
        goal = str(_res(cfg.get("goal", ""), item, idx, "goal"))
        session_id = str(_res(cfg.get("session_id", ""), item, idx, "session_id")).strip()

        messages: list[dict[str, Any]] = []
        prior_turns = 0
        if session_id and store is not None and memory_window > 0:
            hist = store.get_agent_memory(session_id, window=memory_window)
            prior_turns = len(hist)
            for h in hist:
                messages.append({"role": h["role"], "content": h["content"]})
        messages.append({"role": "user", "content": goal})

        tool_log: list[dict[str, Any]] = []
        final_ans: Any = None
        budget_stopped = False
        routed_for_approval = False
        tot_usage = {
            "provider": provider,
            "model": model,
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
            "cost_usd": 0.0,
            "latency_ms": 0.0,
        }

        wf_remaining_budget = (workflow or {}).get("_runtime_remaining_cost_usd")
        wf_budget_cap = float(wf_remaining_budget) if wf_remaining_budget is not None else 0.0
        approved_plan_token = (workflow or {}).get("_runtime_approved_plan_token")

        for step in range(max_steps):
            if max_cost_usd > 0 and tot_usage["cost_usd"] >= max_cost_usd:
                budget_stopped = True
                final_ans = f"Stopped: cost budget (${max_cost_usd:.4f}) reached."
                break
            if wf_budget_cap > 0 and tot_usage["cost_usd"] >= wf_budget_cap:
                raise RuntimeError(
                    f"CostBudgetExceeded: agent cost (${tot_usage['cost_usd']:.6f}) reached workflow max_cost_usd remaining (${wf_budget_cap:.6f})"
                )

            r_llm = await call_llm_with_tools(
                provider=provider,
                model=model,
                messages=messages,
                tools=tool_schemas,
                system_prompt=system_prompt,
                api_key=api_key,
                base_url=base_url,
            )
            u = r_llm["usage"]
            tot_usage["prompt_tokens"] += u["prompt_tokens"]
            tot_usage["completion_tokens"] += u["completion_tokens"]
            tot_usage["total_tokens"] += u["total_tokens"]
            tot_usage["cost_usd"] = round(tot_usage["cost_usd"] + u["cost_usd"], 6)
            tot_usage["latency_ms"] = round(tot_usage["latency_ms"] + u["latency_ms"], 1)

            # In-loop workflow cost budget check right after each LLM call (never wait for node end!)
            if wf_budget_cap > 0 and tot_usage["cost_usd"] > wf_budget_cap:
                raise RuntimeError(
                    f"CostBudgetExceeded: agent cumulative cost (${tot_usage['cost_usd']:.6f}) exceeded workflow remaining budget (${wf_budget_cap:.6f})"
                )

            tcalls = r_llm.get("tool_calls") or []
            if not tcalls:
                final_ans = r_llm.get("text") or ""
                break

            # Execute requested tool calls
            observations: list[str] = []
            for tc in tcalls:
                tname = str(tc.get("name") or "")
                targs = tc.get("arguments") if isinstance(tc.get("arguments"), dict) else {}
                tmeta = tool_registry.get(tname)
                if not tmeta:
                    obs = f"Error: unknown tool '{tname}'"
                    tool_log.append({"step": step + 1, "tool": tname, "arguments": targs, "observation": obs})
                    observations.append(f"[{tname}] {obs}")
                    continue

                # Side-effect gating + Server-Side Signed, Single-Use, Expiring Plan Approval!
                # NEVER trust item["approved_agent_plan"] — approval comes ONLY from server-side DB records created by /approve.
                if _is_side_effect_tool(tname, tmeta):
                    if simulate:
                        obs = json.dumps({"simulated": True, "would_call_tool": tname, "arguments": targs})
                        tool_log.append({"step": step + 1, "tool": tname, "arguments": targs, "simulated": True, "observation": obs})
                        observations.append(f"[{tname}] {obs}")
                        continue

                    server_plan = None
                    if store is not None and execution_id and hasattr(store, "get_approved_agent_plan"):
                        server_plan = store.get_approved_agent_plan(execution_id, token=approved_plan_token)

                    if server_plan is not None:
                        verify_signed_agent_plan(
                            store.signing_key(),
                            server_plan,
                            execution_id=execution_id,
                            tool=tname,
                            arguments=targs,
                        )
                        if not store.consume_agent_plan(server_plan["id"]):
                            raise ValueError("Agent approval already consumed (single-use approval cannot be replayed)")
                    elif require_approval:
                        rationale = str(r_llm.get("text") or f"Agent proposes calling side-effect tool '{tname}'.").strip()
                        action_plan = build_agent_action_plan(tname, targs, rationale)
                        pending_payload = {
                            **item,
                            "agent_pending_tool": tname,
                            "agent_pending_arguments": targs,
                            "agent_plan": action_plan,
                            "agent_tool_log": tool_log,
                            "session_id": session_id,
                            "llm_usage": tot_usage,
                        }
                        if gate_mode == "route":
                            approval_out.append(pending_payload)
                            routed_for_approval = True
                            break
                        token = py_secrets.token_urlsafe(16)
                        raise pause_exc_cls(
                            {
                                "token": token,
                                "node_type": "human_approval",
                                "mode": "approval",
                                "title": f"Approve Agent Action Plan: {tname}",
                                "summary": f"Tool '{tname}' | Args: {json.dumps(targs)[:260]} | Why: {rationale[:180]}",
                                "form_fields": "approver,comment",
                                "resume_at": None,
                                "items": [pending_payload],
                                "approve_url": f"/approve/{execution_id}/{token}",
                                "resume_url": f"/resume/{execution_id}/{token}",
                            }
                        )

                # Execute safe / approved tool
                if tmeta["kind"] == "builtin":
                    if tname == "now":
                        obs = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
                    elif tname == "python_eval":
                        obs = str(safe_eval_arithmetic(str(targs.get("expr", ""))))
                    elif tname == "http_get":
                        u_str = str(targs.get("url") or "")
                        if allowed_domains:
                            host = (urlparse(u_str).hostname or "").lower()
                            if host not in allowed_domains:
                                raise ValueError(f"http_get blocked: host '{host}' not in allowed_domains")
                        async with httpx.AsyncClient(timeout=15.0) as client:
                            r = await client.get(u_str)
                            obs = r.text[:1500]
                    else:
                        obs = f"Unsupported builtin tool: {tname}"
                elif tmeta["kind"] == "workflow":
                    if store is None:
                        raise RuntimeError("Sub-workflow tool requires a Store instance")
                    if depth >= 5:
                        raise RecursionError("Sub-workflow recursion depth limit (5) exceeded in agent tool")
                    child_wf = store.get_workflow(tmeta["workflow_id"])
                    if not child_wf:
                        raise ValueError(f"Tool workflow not found: {tmeta['workflow_id']}")
                    from flowforge.engine import run_workflow

                    payload_arg = targs.get("payload") if isinstance(targs.get("payload"), dict) else targs
                    child_res = await run_workflow(
                        child_wf,
                        secrets_map,
                        trigger_type="agent_tool",
                        trigger_payload=payload_arg,
                        store=store,
                        depth=depth + 1,
                        simulate=simulate,
                    )
                    # Collect terminal outputs
                    last_out = []
                    for nr in child_res.get("node_results", {}).values():
                        for plist in (nr.get("outputs") or {}).values():
                            if plist:
                                last_out = plist
                    obs = json.dumps({"status": child_res["status"], "output": last_out[:3]}, default=str)[:1500]
                elif tmeta["kind"] == "mcp":
                    async with httpx.AsyncClient(timeout=15.0) as client:
                        r = await client.post(
                            tmeta["mcp_url"],
                            json={"jsonrpc": "2.0", "id": step + 1, "method": "tools/call", "params": {"name": tname, "arguments": targs}},
                        )
                        r.raise_for_status()
                        obs = json.dumps(r.json().get("result"), default=str)[:1500]
                else:
                    obs = "Unknown tool kind"

                tool_log.append({"step": step + 1, "tool": tname, "arguments": targs, "observation": obs[:400]})
                observations.append(f"Tool '{tname}' returned: {obs}")

            if routed_for_approval:
                break

            messages.append({"role": "assistant", "content": r_llm.get("text") or f"Called tools: {[c['name'] for c in tcalls]}"})
            messages.append({"role": "user", "content": "\n".join(observations)})

        if routed_for_approval:
            continue

        if final_ans is None:
            final_ans = "Agent reached max_steps without a final response."

        # Persist conversation turn in SQLite memory
        if session_id and store is not None and memory_window > 0:
            store.append_agent_memory(session_id, "user", goal)
            store.append_agent_memory(session_id, "assistant", final_ans if isinstance(final_ans, str) else json.dumps(final_ans))

        main_out.append(
            {
                **item,
                "agent_answer": final_ans,
                "agent_steps": tool_log,
                "agent_session_id": session_id or None,
                "agent_memory_turns_loaded": prior_turns,
                "agent_budget_stopped": budget_stopped,
                "llm_usage": tot_usage,
            }
        )

    return {"main": main_out, "approval_required": approval_out}
