"""E15 Backfills, E17 Parameterized Templates & Part 4 Model Governance (Agent Explain-and-Check Plan Review)."""

from __future__ import annotations

import asyncio
import calendar
import datetime
import hashlib
import hmac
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
    """Part 4 Explain-and-Check: structured side-effect action plan with canonical arguments hash."""
    return {
        "tool": str(tool),
        "arguments": arguments or {},
        "rationale": str(rationale or f"Agent proposes calling side-effect tool '{tool}'."),
        "plan_hash": compute_plan_hash(tool, arguments or {}),
    }


def sign_agent_plan(
    secret_key: bytes,
    *,
    execution_id: str,
    token: str,
    tool: str,
    args_hash: str,
    approver: str,
    expires_at: str,
) -> str:
    """Bind an approval record to a server-held key via HMAC-SHA256."""
    msg = "|".join(
        [
            str(execution_id),
            str(token),
            str(tool),
            str(args_hash),
            str(approver),
            str(expires_at),
        ]
    ).encode("utf-8")
    return hmac.new(secret_key, msg, hashlib.sha256).hexdigest()


def verify_signed_agent_plan(
    secret_key: bytes,
    record: dict[str, Any],
    *,
    execution_id: str,
    tool: str,
    arguments: dict[str, Any],
    now_dt: datetime.datetime | None = None,
) -> None:
    """Verify server-side HMAC signature, single-use status, expiry, execution binding, and zero argument drift."""
    if not isinstance(record, dict):
        raise ValueError("Missing server-side signed agent approval record")

    expected_sig = sign_agent_plan(
        secret_key,
        execution_id=str(record.get("execution_id") or ""),
        token=str(record.get("token") or ""),
        tool=str(record.get("tool") or ""),
        args_hash=str(record.get("args_hash") or ""),
        approver=str(record.get("approver") or ""),
        expires_at=str(record.get("expires_at") or ""),
    )
    actual_sig = str(record.get("hmac_sig") or "")
    if not actual_sig or not hmac.compare_digest(actual_sig, expected_sig):
        raise ValueError("Agent approval HMAC verification failed: stored approval record was tampered with")

    if bool(record.get("consumed")):
        raise ValueError("Agent approval already consumed (single-use approval cannot be replayed)")

    now = now_dt or datetime.datetime.now(datetime.timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=datetime.timezone.utc)
    exp_raw = str(record.get("expires_at") or "").strip()
    if not exp_raw:
        raise ValueError("Agent approval missing expires_at timestamp")
    exp_iso = exp_raw[:-1] + "+00:00" if exp_raw.endswith("Z") else exp_raw
    exp_dt = datetime.datetime.fromisoformat(exp_iso)
    if exp_dt.tzinfo is None:
        exp_dt = exp_dt.replace(tzinfo=datetime.timezone.utc)
    if now >= exp_dt:
        raise ValueError(f"Agent approval expired at {exp_raw}")

    if str(record.get("execution_id") or "") != str(execution_id):
        raise ValueError("Agent approval does not match this execution_id")

    actual_hash = compute_plan_hash(tool, arguments or {})
    if str(record.get("tool") or "") != str(tool) or actual_hash != str(record.get("args_hash") or ""):
        raise ValueError(
            f"Agent plan drift blocked: approved tool '{record.get('tool')}' does not match attempted call '{tool}' with args {arguments}"
        )
