"""A7 & Phase 6.5: Workflow Regression Test & Eval Runner (exact, approx, contains, exists)."""

from __future__ import annotations

from typing import Any

from flowforge.engine import run_workflow
from flowforge.expressions import _get_path
from flowforge.storage import Store


def _check_assertion(ex: dict[str, Any], assertion: dict[str, Any]) -> dict[str, Any]:
    nid = str(assertion.get("node_id") or "")
    port = str(assertion.get("port") or "main")
    field = str(assertion.get("field") or "")
    op = str(assertion.get("op") or "equals").lower()
    expected = assertion.get("expected")
    tol = float(assertion.get("tolerance") or 0.01)

    nres = (ex.get("node_results") or {}).get(nid)
    if not nres:
        return {"ok": False, "assertion": assertion, "actual": None, "reason": f"Node '{nid}' did not run"}
    outs = (nres.get("outputs") or {}).get(port)
    if outs is None:
        # Fallback to first non-empty port if caller didn't specify port
        all_items = [it for plist in (nres.get("outputs") or {}).values() for it in plist]
    else:
        all_items = outs
    first = all_items[0] if all_items else {}
    actual = _get_path(first, field) if field else first

    ok = False
    if op == "exists":
        ok = actual is not None and actual != ""
    elif op == "equals":
        ok = actual == expected or str(actual) == str(expected)
    elif op == "contains":
        ok = str(expected).lower() in str(actual or "").lower()
    elif op == "approx":
        try:
            ok = abs(float(actual) - float(expected)) <= tol
        except (TypeError, ValueError):
            ok = False
    elif op == "status":
        actual = nres.get("status")
        ok = str(actual) == str(expected)

    return {
        "ok": ok,
        "node_id": nid,
        "field": field,
        "op": op,
        "expected": expected,
        "actual": actual,
    }


async def run_workflow_evals(store: Store, workflow_id: str, *, min_score: float = 1.0) -> dict[str, Any]:
    """Run all saved eval/regression test cases for a workflow and store versioned score."""
    wf = store.get_workflow(workflow_id)
    if not wf:
        raise ValueError(f"Workflow not found: {workflow_id}")
    cases = store.list_eval_cases(workflow_id)
    versions = store.list_workflow_versions(workflow_id, limit=1)
    ver_num = int(versions[0]["version_num"]) if versions else 0

    results: list[dict[str, Any]] = []
    passed_cases = 0
    for c in cases:
        rec = await run_workflow(
            wf,
            store.get_secrets_map(),
            trigger_type="eval",
            trigger_payload=c.get("trigger_payload"),
            store=store,
        )
        checks = [_check_assertion(rec, a) for a in (c.get("assertions") or [])]
        case_ok = rec["status"] == "success" and all(ch["ok"] for ch in checks)
        if case_ok:
            passed_cases += 1
        results.append({
            "case_id": c["id"],
            "name": c["name"],
            "passed": case_ok,
            "run_status": rec["status"],
            "checks": checks,
        })

    total = len(cases)
    score = round(passed_cases / total, 4) if total else 1.0
    report = {
        "workflow_id": workflow_id,
        "workflow_name": wf["name"],
        "version_num": ver_num,
        "score": score,
        "min_score": min_score,
        "gate_passed": score >= min_score,
        "passed_cases": passed_cases,
        "total_cases": total,
        "cases": results,
    }
    if total:
        store.save_eval_run(workflow_id, ver_num, score, passed_cases, total, report)
    return report
