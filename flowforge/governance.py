"""E15 Backfills, E17 Parameterized Templates & Part 4 Model Governance (Agent Explain-and-Check Plan Review)."""

from __future__ import annotations

import asyncio
import calendar
import datetime
import hashlib
import json
import uuid
from typing import Any

from flowforge.calendar_sa import is_business_day


def generate_backfill_periods(
    start_date: str,
    end_date: str,
    *,
    step: str = "daily",
    extra_closures: list[str] | None = None,
    max_periods: int = 120,
) -> list[datetime.datetime]:
    """Generate UTC period timestamps for E15 backfills (daily, business_days, or monthly)."""
    sd = datetime.date.fromisoformat(str(start_date).strip()[:10])
    ed = datetime.date.fromisoformat(str(end_date).strip()[:10])
    if ed < sd:
        raise ValueError("end_date must be on or after start_date")

    mode = str(step or "daily").strip().lower()
    periods: list[datetime.datetime] = []

    if mode == "monthly":
        y, m = sd.year, sd.month
        while len(periods) < max_periods:
            day = min(sd.day, calendar.monthrange(y, m)[1])
            cur = datetime.date(y, m, day)
            if cur > ed:
                break
            periods.append(datetime.datetime(cur.year, cur.month, cur.day, 9, 0, 0, tzinfo=datetime.timezone.utc))
            m += 1
            if m > 12:
                m = 1
                y += 1
    else:
        cur = sd
        while cur <= ed and len(periods) < max_periods:
            if mode == "business_days":
                if is_business_day(cur, extra_closures=extra_closures):
                    periods.append(datetime.datetime(cur.year, cur.month, cur.day, 9, 0, 0, tzinfo=datetime.timezone.utc))
            else:
                periods.append(datetime.datetime(cur.year, cur.month, cur.day, 9, 0, 0, tzinfo=datetime.timezone.utc))
            cur += datetime.timedelta(days=1)

    return periods


async def run_workflow_backfill(
    workflow: dict[str, Any],
    store: Any,
    start_date: str,
    end_date: str,
    *,
    step: str = "daily",
    parallel: bool = False,
    max_concurrency: int = 4,
    payload: dict[str, Any] | None = None,
    simulate: bool = False,
    env: str | None = None,
) -> dict[str, Any]:
    """E15: Execute a workflow for every period in [start_date, end_date] with $now/$today pinned to that period."""
    from flowforge.engine import run_workflow

    periods = generate_backfill_periods(start_date, end_date, step=step)
    secrets = store.get_secrets_map()
    sem = asyncio.Semaphore(max(1, min(int(max_concurrency), 16)))

    async def _run_period(dt: datetime.datetime) -> dict[str, Any]:
        async with sem:
            rec = await run_workflow(
                workflow,
                secrets,
                trigger_type="backfill",
                trigger_payload=payload,
                store=store,
                simulate=simulate,
                now_override=dt,
                env_override=env,
            )
            saved = store.save_execution(rec)
            return {
                "period": dt.strftime("%Y-%m-%d"),
                "now": dt.isoformat(timespec="seconds"),
                "execution_id": saved["id"],
                "status": saved["status"],
                "duration_ms": saved["duration_ms"],
            }

    if parallel:
        runs = list(await asyncio.gather(*(_run_period(dt) for dt in periods)))
    else:
        runs = []
        for dt in periods:
            runs.append(await _run_period(dt))

    return {
        "workflow_id": workflow["id"],
        "start_date": start_date,
        "end_date": end_date,
        "step": step,
        "parallel": parallel,
        "total_runs": len(runs),
        "succeeded": sum(1 for r in runs if r["status"] == "success"),
        "runs": runs,
    }


def instantiate_template(
    template: dict[str, Any],
    param_values: dict[str, Any],
    *,
    new_name: str | None = None,
    new_id: str | None = None,
) -> dict[str, Any]:
    """E17: Substitute {{param.<name>}} placeholders in a saved template using provided values + defaults."""
    resolved: dict[str, Any] = {}
    for p in template.get("parameters") or []:
        if not isinstance(p, dict):
            continue
        pname = str(p.get("name") or "").strip()
        if not pname:
            continue
        if pname in param_values and param_values[pname] is not None:
            resolved[pname] = param_values[pname]
        elif "default" in p:
            resolved[pname] = p["default"]
        elif p.get("required"):
            raise ValueError(f"Missing required template parameter: '{pname}'")
    for k, v in (param_values or {}).items():
        if k not in resolved:
            resolved[k] = v

    def _sub(obj: Any) -> Any:
        if isinstance(obj, str):
            out = obj
            for k, v in resolved.items():
                tok_a = "{{param." + k + "}}"
                tok_b = "{{ param." + k + " }}"
                if out == tok_a or out == tok_b:
                    return v
                out = out.replace(tok_a, str(v)).replace(tok_b, str(v))
            return out
        if isinstance(obj, list):
            return [_sub(x) for x in obj]
        if isinstance(obj, dict):
            return {k: _sub(v) for k, v in obj.items()}
        return obj

    wf = _sub(template["workflow"])
    wf["id"] = new_id or f"wf_{uuid.uuid4().hex[:8]}"
    if new_name:
        wf["name"] = new_name
    elif not wf.get("name"):
        wf["name"] = f"{template['name']} (Instance)"
    return wf


def compute_plan_hash(tool: str, arguments: dict[str, Any]) -> str:
    """Deterministic SHA-256 hash of an agent's proposed side-effect tool call."""
    canonical = json.dumps({"tool": str(tool), "arguments": arguments or {}}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_agent_action_plan(tool: str, arguments: dict[str, Any], rationale: str = "") -> dict[str, Any]:
    """Part 4 Explain-and-Check: structured side-effect action plan with tamper-evident hash."""
    return {
        "tool": str(tool),
        "arguments": arguments or {},
        "rationale": str(rationale or f"Agent proposes calling side-effect tool '{tool}'."),
        "plan_hash": compute_plan_hash(tool, arguments or {}),
    }


def verify_approved_plan(approved_plan: dict[str, Any], tool: str, arguments: dict[str, Any]) -> None:
    """Block execution if the agent drifts from the human-approved tool or arguments."""
    if not isinstance(approved_plan, dict):
        raise ValueError("Invalid approved_agent_plan structure")
    expected_hash = str(approved_plan.get("plan_hash") or "").strip()
    actual_hash = compute_plan_hash(tool, arguments or {})
    if not expected_hash or actual_hash != expected_hash:
        raise ValueError(
            f"Agent plan drift blocked: approved tool '{approved_plan.get('tool')}' does not match attempted call '{tool}' with args {arguments}"
        )
