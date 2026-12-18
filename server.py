"""FlowForge — FastAPI server, Host/Origin guard (S1), SSE runner, durable job queue (E3), webhook auth & E4 responses."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import html
import json
import os
import secrets as py_secrets
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse

import httpx

from croniter import croniter
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import flowforge.nodes as ff_nodes
from flowforge.auth import (
    SESSION_COOKIE_NAME,
    build_entra_authorize_url,
    compute_item_version,
    create_signed_session_token,
    entra_config,
    is_entra_configured,
    resolve_request_identity,
)
from flowforge.binary import resolve_binary_ref, save_binary
from flowforge.calendar_sa import is_business_calendar_due, preview_next_run_dates
from flowforge.diffing import diff_workflow_versions
from flowforge.drafter import draft_workflow_from_prompt
from flowforge.engine import TRIGGER_TYPES, maybe_trigger_error_workflow, run_single_node, run_workflow
from flowforge.evals import run_workflow_evals
from flowforge.evidence import build_evidence_pack_zip
from flowforge.exporter import export_workflow_to_databricks, export_workflow_to_python
from flowforge.expressions import ExpressionError, resolve_value
from flowforge.governance import instantiate_template, run_workflow_backfill
from flowforge.importer import import_n8n_workflow
from flowforge.linter import lint_workflow
from flowforge.mcp_authoring import MCP_AUTHORING_TOOL_NAMES, MCP_AUTHORING_TOOL_SPECS, handle_mcp_authoring_tool
from flowforge.narrative import build_run_narrative
from flowforge.openapi_gen import generate_openapi_nodes, load_openapi_spec
from flowforge.ops import compute_operations_metrics, export_opportunity_tracker_csv
from flowforge.policy import evaluate_policies, load_policies
from flowforge.queue import JobQueue
from flowforge.schemas import build_node_json_schema, render_nodes_docs_html
from flowforge.seed import seed_if_empty
from flowforge.storage import DEFAULT_DB, Store
from flowforge.tools import load_tools_allowlist
from flowforge.validator import is_draft_workflow, validate_workflow

STATIC_DIR = Path(__file__).resolve().parent / "static"
store = Store(Path(os.getenv("FLOWFORGE_DB", str(DEFAULT_DB))))
seed_if_empty(store)
job_queue = JobQueue(lambda: store)

_last_scheduled: dict[str, float] = {}
_oauth_pkce_pending: dict[str, dict[str, Any]] = {}
VALID_CRED_KINDS = {"bearer", "basic", "api_key_header", "oauth2", "smtp"}
ALLOWED_LOCAL_HOSTS: set[str] = {"localhost", "127.0.0.1", "::1", "[::1]"}
STATE_CHANGING_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
JSON_REQUIRED_METHODS = {"POST", "PUT", "PATCH"}


def _extract_hostname(host_header: str) -> str:
    raw = (host_header or "").strip().lower()
    if not raw:
        return ""
    if raw.startswith("["):
        end = raw.find("]")
        return raw[: end + 1] if end != -1 else raw
    return raw.split(":", 1)[0]


def is_schedule_due(cfg: dict[str, Any], last_ts: float, now_ts: float) -> bool:
    """Check whether a schedule_trigger (business_calendar, 5-field cron, or interval_seconds) is due."""
    bcal = str(cfg.get("business_calendar") or "").strip()
    if bcal:
        now_dt = datetime.fromtimestamp(now_ts, tz=timezone.utc)
        last_dt = datetime.fromtimestamp(last_ts, tz=timezone.utc) if last_ts else None
        if last_dt and last_dt.date() == now_dt.date():
            return False
        closures = [c.strip() for c in str(cfg.get("extra_closures") or "").split(",") if c.strip()]
        try:
            return is_business_calendar_due(bcal, now_dt.date(), extra_closures=closures)
        except ValueError:
            return False
    cron_expr = str(cfg.get("cron") or "").strip()
    if cron_expr:
        if not croniter.is_valid(cron_expr):
            return False
        base = datetime.fromtimestamp(last_ts or (now_ts - 60.0), tz=timezone.utc)
        next_dt = croniter(cron_expr, base).get_next(datetime)
        return now_ts >= next_dt.timestamp()
    interval = max(10.0, float(cfg.get("interval_seconds", 60)))
    return (now_ts - last_ts) >= interval


def verify_webhook_auth(secret: str, headers: Any, raw_body: bytes) -> bool:
    """Verify X-Webhook-Secret, Authorization: Bearer, or HMAC-SHA256 X-Hub-Signature-256."""
    if not secret:
        return True
    direct = headers.get("x-webhook-secret") or ""
    if direct and hmac.compare_digest(direct, secret):
        return True
    auth = headers.get("authorization") or ""
    if auth.lower().startswith("bearer "):
        token = auth[7:].strip()
        if hmac.compare_digest(token, secret):
            return True
    sig = headers.get("x-hub-signature-256") or ""
    if sig.lower().startswith("sha256="):
        expected = "sha256=" + hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
        if hmac.compare_digest(sig.lower(), expected.lower()):
            return True
    return False


async def _resume_consumed_wait(wait_rec: dict[str, Any], resume_data: dict[str, Any]) -> dict[str, Any]:
    """E5: Resume a paused workflow execution from its persisted Wait / Human Approval checkpoint."""
    wf = store.get_workflow(wait_rec["workflow_id"])
    if not wf:
        raise HTTPException(status_code=404, detail=f"Workflow not found: {wait_rec['workflow_id']}")
    prior_ex = store.get_execution(wait_rec["execution_id"])
    prior_results = (prior_ex or {}).get("node_results") or {}
    waiting_items = wait_rec.get("items") or [{}]
    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")

    if wait_rec["node_type"] == "human_approval":
        decision = str(resume_data.get("decision") or "approved").strip().lower()
        if decision not in ("approved", "rejected"):
            decision = "rejected" if decision in ("reject", "deny", "denied", "no", "false") else "approved"
        approver = str(resume_data.get("approver") or "Local Approver").strip()
        comment = str(resume_data.get("comment") or "").strip()
        channel = str(resume_data.get("channel") or "web").strip()
        applied_edits = resume_data.get("_applied_edits") if isinstance(resume_data.get("_applied_edits"), dict) else {}
        all_votes = resume_data.get("_all_votes") if isinstance(resume_data.get("_all_votes"), list) else []
        approvers_list = [v["approver"] for v in all_votes] or [approver]

        # Security Fix 1: When approving an AI agent action plan, store an HMAC-signed, single-use, expiring
        # server-side approval record (never trusted from item data).
        first_wait_item = waiting_items[0] if waiting_items and isinstance(waiting_items[0], dict) else {}
        agent_plan = first_wait_item.get("agent_plan") if isinstance(first_wait_item.get("agent_plan"), dict) else None
        signed_plan_token: str | None = None
        if decision == "approved" and agent_plan and agent_plan.get("tool"):
            store.create_approved_agent_plan(
                execution_id=wait_rec["execution_id"],
                token=wait_rec["token"],
                tool=str(agent_plan["tool"]),
                arguments=agent_plan.get("arguments") if isinstance(agent_plan.get("arguments"), dict) else {},
                rationale=str(agent_plan.get("rationale") or ""),
                approver=approver,
            )
            signed_plan_token = wait_rec["token"]

        paused_node = next((n for n in (wf.get("nodes") or []) if n.get("id") == wait_rec["node_id"]), None)
        if decision == "approved" and signed_plan_token and paused_node and paused_node.get("type") == "ai_agent":
            # Re-execute the paused ai_agent node once with the server-side signed plan token!
            rec = await run_workflow(
                wf,
                store.get_secrets_map(),
                trigger_type=(prior_ex or {}).get("trigger_type", "resume"),
                store=store,
                execution_id=wait_rec["execution_id"],
                retry_from_node_id=wait_rec["node_id"],
                prior_node_results=prior_results,
                approved_plan_token=signed_plan_token,
            )
            saved = store.save_execution(rec)
            if saved["status"] == "error":
                await maybe_trigger_error_workflow(store, wf, saved)
            return saved

        enriched = []
        for it in waiting_items:
            updated_it = dict(it) if isinstance(it, dict) else {"value": it}
            if applied_edits:
                if isinstance(updated_it.get("fields"), dict):
                    updated_it["fields"] = {**updated_it["fields"], **applied_edits}
                updated_it = {**updated_it, **applied_edits}
            updated_it.update(
                {
                    "approval_decision": decision,
                    "approval_comment": comment,
                    "approver": approver,
                    "approvers": approvers_list,
                    "approval_channel": channel,
                    "approval_edits": applied_edits,
                    "approved_at": now_iso,
                }
            )
            enriched.append(updated_it)
        resume_outputs = {decision: enriched}
        resume_meta = {
            "decision": decision,
            "approver": approver,
            "approvers": approvers_list,
            "comment": comment,
            "channel": channel,
            "edits": applied_edits,
            "approved_at": now_iso,
        }
    else:
        enriched = [{**it, **(resume_data if isinstance(resume_data, dict) else {}), "resumed_at": now_iso} for it in waiting_items]
        resume_outputs = {"main": enriched}
        resume_meta = {"mode": wait_rec["mode"], "resumed_at": now_iso, "data": resume_data}

    rec = await run_workflow(
        wf,
        store.get_secrets_map(),
        trigger_type=(prior_ex or {}).get("trigger_type", "resume"),
        store=store,
        execution_id=wait_rec["execution_id"],
        resume_state={
            "prior_node_results": prior_results,
            "resume_node_id": wait_rec["node_id"],
            "resume_outputs": resume_outputs,
            "resume_meta": resume_meta,
        },
        approved_plan_token=signed_plan_token if wait_rec["node_type"] == "human_approval" else None,
    )
    saved = store.save_execution(rec)
    if saved["status"] == "error":
        await maybe_trigger_error_workflow(store, wf, saved)
    return saved


async def _scheduler_loop() -> None:
    """Poll due cron schedules and due durable Wait timers (surviving restarts)."""
    tick = 0
    while True:
        try:
            # E5: Resume any duration / until_date waits whose resume_at has passed
            for w in store.list_due_waits():
                consumed = store.consume_wait(w["token"], w["execution_id"])
                if consumed:
                    asyncio.create_task(_resume_consumed_wait(consumed, {"resumed_by": "timer"}))

            # H: Durable escalation timers surviving restarts
            for ew in store.list_due_escalations():
                store.mark_wait_escalated(ew["token"])
                if ew.get("escalate_action") == "auto_reject":
                    consumed = store.consume_wait(ew["token"], ew["execution_id"])
                    if consumed:
                        asyncio.create_task(
                            _resume_consumed_wait(
                                consumed,
                                {
                                    "decision": "rejected",
                                    "approver": "Escalation Timer",
                                    "comment": "Auto-rejected after escalation timeout",
                                    "channel": "escalation",
                                },
                            )
                        )

            # Cron / interval triggers every ~5 seconds
            if tick % 5 == 0:
                now_ts = time.time()
                for wf in store.list_workflows():
                    if not wf.get("active"):
                        continue
                    sched_nodes = [n for n in wf.get("nodes", []) if n.get("type") == "schedule_trigger"]
                    if not sched_nodes:
                        continue
                    cfg = sched_nodes[0].get("config") or {}
                    last = _last_scheduled.get(wf["id"], 0.0)
                    if is_schedule_due(cfg, last, now_ts):
                        _last_scheduled[wf["id"]] = now_ts
                        job_queue.enqueue(wf, trigger_type="schedule", payload=None)
            tick += 1
        except Exception:
            pass
        await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    job_queue.start()
    task = asyncio.create_task(_scheduler_loop())
    try:
        yield
    finally:
        task.cancel()
        await job_queue.stop()


app = FastAPI(title="FlowForge", version="1.1.0", lifespan=lifespan)


# --- S1: Local-only Host, Origin & Content-Type protection middleware ---
@app.middleware("http")
async def local_host_and_origin_guard(request: Request, call_next):
    path = request.url.path
    method = request.method.upper()
    is_webhook = path.startswith("/webhook/")

    if not is_webhook:
        host_header = request.headers.get("host", "")
        hostname = _extract_hostname(host_header)
        if hostname not in ALLOWED_LOCAL_HOSTS:
            return JSONResponse({"detail": f"Forbidden Host header: {host_header}"}, status_code=403)

        if method in STATE_CHANGING_METHODS:
            origin = (request.headers.get("origin") or "").strip()
            if origin:
                parsed = urlparse(origin)
                o_host = (parsed.hostname or "").lower()
                allowed_origin_hosts = {h.strip("[]") for h in ALLOWED_LOCAL_HOSTS}
                if o_host not in allowed_origin_hosts:
                    return JSONResponse({"detail": f"Forbidden cross-site Origin: {origin}"}, status_code=403)
                # If both Host and Origin specify ports, they must match
                host_port = host_header.rsplit(":", 1)[1] if ":" in host_header and not host_header.endswith("]") else None
                if parsed.port and host_port and str(parsed.port) != host_port:
                    return JSONResponse({"detail": f"Origin port mismatch: {origin}"}, status_code=403)

    # Require Content-Type: application/json on /mcp and /api/* POST/PUT/PATCH to force CORS preflight
    if (path == "/mcp" or path.startswith("/api/")) and method in JSON_REQUIRED_METHODS:
        ctype = (request.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
        if ctype != "application/json":
            return JSONResponse(
                {"detail": "Unsupported Media Type: Content-Type must be application/json"},
                status_code=415,
            )

    return await call_next(request)


if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class WorkflowPayload(BaseModel):
    id: str | None = None
    name: str = "Untitled Workflow"
    description: str = ""
    active: bool = False
    mcp_exposed: bool | None = None
    draft: bool | None = None
    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []
    settings: dict[str, Any] = {}


class SecretPayload(BaseModel):
    key: str
    value: str


class CredentialPayload(BaseModel):
    id: str | None = None
    name: str
    kind: str
    data: dict[str, Any] = {}


class ExpressionPreviewPayload(BaseModel):
    template: str
    item: dict[str, Any] = {}
    items: list[dict[str, Any]] | None = None
    node_outputs: dict[str, list[dict[str, Any]]] = {}
    workflow_id: str | None = None
    field_name: str = ""


@app.get("/")
def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
def health():
    return {"status": "ok", "version": "1.1.0", "nodes": len(ff_nodes.NODE_CATALOG)}


@app.get("/api/nodes")
def list_nodes():
    return {"nodes": ff_nodes.NODE_CATALOG}


@app.get("/api/nodes/{node_type}/schema")
def get_node_schema_endpoint(node_type: str):
    """Return full JSON Schema, defaults, expression fields, output port examples & example node."""
    sch = build_node_json_schema(node_type)
    if not sch:
        raise HTTPException(status_code=404, detail=f"Unknown node type: {node_type}")
    return sch


@app.get("/docs/nodes", response_class=HTMLResponse)
def nodes_docs_page():
    """Auto-generated node reference docs built directly from GET /api/nodes/{type}/schema."""
    return HTMLResponse(render_nodes_docs_html())


@app.get("/api/authoring-audit")
def list_authoring_audit_endpoint(workflow_id: str | None = None, limit: int = 50):
    return {"entries": store.list_authoring_audit(workflow_id=workflow_id or None, limit=limit)}


@app.get("/api/schedule/preview")
def preview_business_calendar_endpoint(expr: str, count: int = 12, start_date: str | None = None, extra_closures: str = ""):
    """Part 4: Preview the next N run dates for a South African business-calendar schedule expression."""
    import datetime as _dt

    try:
        ref = _dt.date.fromisoformat(start_date[:10]) if start_date else None
        closures = [c.strip() for c in extra_closures.split(",") if c.strip()]
        dates = preview_next_run_dates(expr, start_date=ref, count=count, extra_closures=closures)
        return {"expr": expr, "count": len(dates), "dates": dates}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/policies")
def get_policies_endpoint():
    """Part 4: Return active policies.toml rules and recorded time-bound exceptions."""
    return load_policies()


@app.get("/api/workflows/{wf_id}/policy-check")
def check_workflow_policy_endpoint(wf_id: str):
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    viols = evaluate_policies(wf)
    return {"workflow_id": wf_id, "compliant": len(viols) == 0, "violations": viols}


@app.get("/api/tools")
def list_allowlisted_tools():
    return {"tools": list(load_tools_allowlist().values())}


@app.get("/api/impact")
def get_impact_dashboard():
    return store.get_impact_summary()


@app.get("/api/audit/verify")
def verify_audit_chain_endpoint():
    return store.verify_audit_chain()


@app.get("/api/workflows/{wf_id}/lint")
def lint_workflow_endpoint(wf_id: str):
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    return lint_workflow(wf)


@app.get("/api/workflows/{wf_id}/export-python", response_class=PlainTextResponse)
def export_workflow_python_endpoint(wf_id: str):
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    code = export_workflow_to_python(wf)
    return PlainTextResponse(
        code,
        media_type="text/x-python",
        headers={"Content-Disposition": f'attachment; filename="{wf_id}.py"'},
    )


@app.get("/api/binary/{ex_id}/{filename}")
def get_binary_attachment(ex_id: str, filename: str, download: int = 0):
    """E7: Serve binary execution attachments for preview or download."""
    try:
        path = resolve_binary_ref(f"{ex_id}/{filename}")
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    headers = {}
    if download:
        headers["Content-Disposition"] = f'attachment; filename="{path.name}"'
    return FileResponse(path, headers=headers)


@app.post("/api/plugins/reload")
def reload_plugins_endpoint():
    cat = ff_nodes.reload_plugins()
    return {"count": len(cat), "nodes": cat}


@app.post("/api/plugins/import-openapi")
async def import_openapi_plugins(request: Request):
    """B1: Generate drop-in FlowForge plugin nodes from an OpenAPI 3 spec (JSON or URL)."""
    body = await request.json()
    spec_src = body.get("spec") if isinstance(body, dict) and "spec" in body else body
    prefix = str(body.get("prefix") or "") if isinstance(body, dict) else ""
    write_files = bool(body.get("write_plugin_file", True)) if isinstance(body, dict) else True
    try:
        spec = await load_openapi_spec(spec_src)
        gen = generate_openapi_nodes(spec, prefix=prefix, write_plugin_file=write_files)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"OpenAPI import failed: {exc}")
    if write_files:
        ff_nodes.reload_plugins()
    return {"title": gen["title"], "base_url": gen["base_url"], "auth_hint": gen["auth_hint"], "count": gen["count"], "nodes": gen["nodes"]}


@app.post("/api/workflows/draft")
async def draft_workflow_endpoint(request: Request):
    """A8: Draft a validated, auto-laid-out unsaved workflow from a plain-English description."""
    body = await request.json()
    prompt = str((body or {}).get("prompt") or "").strip()
    if not prompt:
        raise HTTPException(status_code=400, detail="Provide a workflow description in 'prompt'")
    try:
        return draft_workflow_from_prompt(prompt)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/expressions/eval")
def eval_expression_preview(payload: ExpressionPreviewPayload):
    """Live Inspector expression evaluator (E1). Secret values are masked in preview."""
    wf = store.get_workflow(payload.workflow_id) if payload.workflow_id else None
    masked_secrets = {k: "***" for k in store.get_secrets_map().keys()}
    try:
        result = resolve_value(
            payload.template,
            payload.item,
            payload.node_outputs,
            masked_secrets,
            items=payload.items,
            workflow=wf,
            execution_id="preview",
            field_name=payload.field_name,
        )
        return {"ok": True, "result": result, "type": type(result).__name__}
    except ExpressionError as exc:
        return {"ok": False, "error": str(exc)}
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


@app.get("/api/workflows")
def list_workflows():
    return {"workflows": store.list_workflows()}


@app.get("/api/workflows/{wf_id}")
def get_workflow(wf_id: str):
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    return wf


@app.post("/api/workflows/validate")
async def validate_workflow_endpoint(request: Request):
    try:
        raw = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON: {exc}")
    if not isinstance(raw, dict):
        raise HTTPException(status_code=422, detail="Workflow payload must be a JSON object")
    errs = validate_workflow(raw, for_run=False, store=store)
    return {"valid": len(errs) == 0, "errors": errs}


@app.post("/api/workflows")
def create_workflow(payload: WorkflowPayload):
    data = payload.model_dump()
    errs = validate_workflow(data, for_run=False, store=store)
    if errs and not is_draft_workflow(data):
        return JSONResponse({"detail": "Workflow validation failed", "errors": errs}, status_code=422)
    saved = store.save_workflow(data)
    vers = store.list_workflow_versions(saved["id"], limit=1)
    vnum = vers[0]["version_num"] if vers else 1
    store.record_authoring_audit("api", "create_workflow", saved["id"], vnum, vers[0]["summary"] if vers else "Created")
    if is_draft_workflow(saved):
        return {**saved, "validation_errors": errs}
    return saved


@app.put("/api/workflows/{wf_id}")
def update_workflow(wf_id: str, payload: WorkflowPayload):
    data = payload.model_dump()
    data["id"] = wf_id
    errs = validate_workflow(data, for_run=False, store=store)
    if errs and not is_draft_workflow(data):
        return JSONResponse({"detail": "Workflow validation failed", "errors": errs}, status_code=422)
    saved = store.save_workflow(data)
    vers = store.list_workflow_versions(saved["id"], limit=1)
    vnum = vers[0]["version_num"] if vers else 1
    store.record_authoring_audit("api", "update_workflow", saved["id"], vnum, vers[0]["summary"] if vers else "Updated")
    if is_draft_workflow(saved):
        return {**saved, "validation_errors": errs}
    return saved


@app.delete("/api/workflows/{wf_id}")
def delete_workflow(wf_id: str):
    if not store.delete_workflow(wf_id):
        raise HTTPException(status_code=404, detail="Workflow not found")
    return {"deleted": wf_id}


@app.get("/api/workflows/{wf_id}/versions")
def list_workflow_versions_endpoint(wf_id: str, limit: int = 50):
    if not store.get_workflow(wf_id):
        raise HTTPException(status_code=404, detail="Workflow not found")
    return {"versions": store.list_workflow_versions(wf_id, limit=limit)}


@app.get("/api/workflows/{wf_id}/diff")
def diff_workflow_versions_endpoint(wf_id: str, from_version: int, to_version: int | None = None):
    if not store.get_workflow(wf_id):
        raise HTTPException(status_code=404, detail="Workflow not found")
    v1 = store.get_workflow_version(wf_id, from_version)
    if not v1:
        raise HTTPException(status_code=404, detail=f"Version v{from_version} not found")
    if to_version is not None:
        v2 = store.get_workflow_version(wf_id, to_version)
        if not v2:
            raise HTTPException(status_code=404, detail=f"Version v{to_version} not found")
        snap2 = v2["snapshot"]
        eff_to = to_version
    else:
        vers = store.list_workflow_versions(wf_id, limit=1)
        eff_to = vers[0]["version_num"] if vers else from_version
        v2 = store.get_workflow_version(wf_id, eff_to)
        snap2 = v2["snapshot"] if v2 else v1["snapshot"]
    return {"workflow_id": wf_id, "from_version": from_version, "to_version": eff_to, **diff_workflow_versions(v1["snapshot"], snap2)}


@app.post("/api/workflows/{wf_id}/rollback/{version_num}")
def rollback_workflow_endpoint(wf_id: str, version_num: int):
    restored = store.rollback_workflow(wf_id, version_num)
    if not restored:
        raise HTTPException(status_code=404, detail=f"Version v{version_num} not found for workflow {wf_id}")
    vers = store.list_workflow_versions(wf_id, limit=1)
    vnum = vers[0]["version_num"] if vers else 0
    store.record_authoring_audit("api", "rollback_workflow", wf_id, vnum, f"Rolled back to v{version_num}")
    return restored


def _resolve_run_with_payload(body: dict[str, Any]) -> Any:
    """U4: Support explicit payload OR from_execution_id ('Run with…' past run trigger data)."""
    if body.get("from_execution_id"):
        prior = store.get_execution(str(body["from_execution_id"]))
        if not prior:
            raise HTTPException(status_code=404, detail=f"Source execution not found: {body['from_execution_id']}")
        if prior.get("trigger_payload") is not None:
            return prior["trigger_payload"]
        # Fall back to first trigger node's saved output item
        for rec in (prior.get("node_results") or {}).values():
            if isinstance(rec, dict) and rec.get("type") in TRIGGER_TYPES:
                outs = (rec.get("outputs") or {}).get("main") or []
                if outs:
                    return outs[0] if len(outs) == 1 else outs
    if "payload" in body and body["payload"] is not None:
        return body["payload"]
    return None


@app.post("/api/workflows/{wf_id}/run")
async def run_workflow_endpoint(wf_id: str, request: Request):
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    val_errs = validate_workflow(wf, for_run=True)
    if val_errs:
        return JSONResponse({"detail": "Workflow cannot be run: validation failed", "errors": val_errs}, status_code=422)
    trigger_payload = None
    simulate = False
    env_override: str | None = None
    now_override: str | None = None
    try:
        body = await request.json()
        if isinstance(body, dict):
            trigger_payload = _resolve_run_with_payload(body)
            simulate = bool(body.get("simulate", False))
            env_override = body.get("env")
            now_override = body.get("now")
    except HTTPException:
        raise
    except Exception:
        pass
    run_timeout = (wf.get("settings") or {}).get("run_timeout_s")
    rec = await run_workflow(
        wf,
        store.get_secrets_map(),
        trigger_type="simulate" if simulate else "manual",
        trigger_payload=trigger_payload,
        store=store,
        run_timeout_s=float(run_timeout) if run_timeout else None,
        simulate=simulate,
        env_override=env_override,
        now_override=now_override,
    )
    saved = store.save_execution(rec)
    if saved["status"] == "error":
        await maybe_trigger_error_workflow(store, wf, saved)
    return saved


@app.post("/api/workflows/{wf_id}/run-stream")
async def run_workflow_stream_endpoint(wf_id: str, request: Request):
    """Execute a workflow and stream live run_start / node_start / node_done / run_done SSE events."""
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    val_errs = validate_workflow(wf, for_run=True)
    if val_errs:
        return JSONResponse({"detail": "Workflow cannot be run: validation failed", "errors": val_errs}, status_code=422)
    trigger_payload = None
    simulate = False
    try:
        body = await request.json()
        if isinstance(body, dict):
            trigger_payload = _resolve_run_with_payload(body)
            simulate = bool(body.get("simulate", False))
    except HTTPException:
        raise
    except Exception:
        pass

    ex_id = f"ex_{uuid.uuid4().hex[:10]}"
    queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()

    async def on_event(ev: dict[str, Any]) -> None:
        if ev.get("event") != "run_done":
            await queue.put(ev)

    async def worker() -> None:
        try:
            await queue.put({"event": "run_start", "execution_id": ex_id})
            run_timeout = (wf.get("settings") or {}).get("run_timeout_s")
            rec = await run_workflow(
                wf,
                store.get_secrets_map(),
                trigger_type="simulate" if simulate else "manual",
                trigger_payload=trigger_payload,
                store=store,
                on_event=on_event,
                execution_id=ex_id,
                run_timeout_s=float(run_timeout) if run_timeout else None,
                simulate=simulate,
            )
            saved = store.save_execution(rec)
            if saved["status"] == "error":
                await maybe_trigger_error_workflow(store, wf, saved)
            await queue.put({"event": "run_done", "execution": saved})
        except asyncio.CancelledError:
            now = datetime.now(timezone.utc).isoformat(timespec="seconds")
            saved = store.save_execution(
                {
                    "id": ex_id,
                    "workflow_id": wf["id"],
                    "workflow_name": wf.get("name", "Untitled"),
                    "trigger_type": "manual",
                    "status": "cancelled",
                    "error": "Execution stopped by user",
                    "started_at": now,
                    "finished_at": now,
                    "duration_ms": 0.0,
                    "node_results": {},
                }
            )
            await queue.put({"event": "run_done", "execution": saved})
            raise
        except Exception as exc:
            await queue.put({"event": "stream_error", "error": f"{type(exc).__name__}: {exc}"})
        finally:
            await queue.put(None)

    task = asyncio.create_task(worker())
    job_queue.register_external_task(ex_id, task)

    async def event_gen():
        while True:
            ev = await queue.get()
            if ev is None:
                break
            yield f"data: {json.dumps(ev)}\n\n"

    return StreamingResponse(
        event_gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/api/workflows/{wf_id}/run-node/{node_id}")
async def run_single_node_endpoint(wf_id: str, node_id: str, request: Request):
    """Test-run a single node using explicit input_items or upstream outputs from the latest execution."""
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    node = next((n for n in wf.get("nodes", []) if n["id"] == node_id), None)
    if not node:
        raise HTTPException(status_code=404, detail="Node not found")

    body: dict[str, Any] = {}
    try:
        raw = await request.json()
        if isinstance(raw, dict):
            body = raw
    except Exception:
        pass

    input_items = body.get("input_items")
    prior_outputs: dict[str, list[dict[str, Any]]] = body.get("prior_node_outputs") or {}

    if input_items is None and node["type"] not in TRIGGER_TYPES:
        recent = store.list_executions(workflow_id=wf_id, limit=1)
        if recent:
            nres = recent[0].get("node_results") or {}
            by_id = {n["id"]: n for n in wf.get("nodes", [])}
            gathered: list[dict[str, Any]] = []
            for e in wf.get("edges", []):
                if e.get("target") == node_id:
                    src = e.get("source")
                    handle = e.get("sourceHandle") or "main"
                    src_rec = nres.get(src) or {}
                    gathered.extend((src_rec.get("outputs") or {}).get(handle, []))
            if gathered:
                input_items = gathered
            if not prior_outputs:
                for nid, r in nres.items():
                    flat = [it for plist in (r.get("outputs") or {}).values() for it in plist]
                    prior_outputs[nid] = flat
                    if nid in by_id:
                        prior_outputs[by_id[nid].get("name", nid)] = flat

    return await run_single_node(
        wf,
        node_id,
        store.get_secrets_map(),
        input_items=input_items,
        prior_node_outputs=prior_outputs,
        store=store,
    )


@app.post("/api/workflows/import-n8n")
async def import_n8n(request: Request):
    try:
        raw = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON: {exc}")
    converted = import_n8n_workflow(raw)
    report = converted.pop("import_report", {})
    saved = store.save_workflow(converted)
    return {**saved, "import_report": report}


@app.get("/api/workflows/{wf_id}/eval-cases")
def list_eval_cases_endpoint(wf_id: str):
    return {"cases": store.list_eval_cases(wf_id), "runs": store.list_eval_runs(wf_id)}


@app.post("/api/workflows/{wf_id}/eval-cases")
async def save_eval_case_endpoint(wf_id: str, request: Request):
    if not store.get_workflow(wf_id):
        raise HTTPException(status_code=404, detail="Workflow not found")
    body = await request.json()
    return store.save_eval_case(
        wf_id,
        str(body.get("name") or "Eval Case"),
        body.get("trigger_payload"),
        body.get("assertions") or [],
        case_id=body.get("id"),
    )


@app.post("/api/workflows/{wf_id}/eval")
async def run_eval_endpoint(wf_id: str, min_score: float = 1.0):
    if not store.get_workflow(wf_id):
        raise HTTPException(status_code=404, detail="Workflow not found")
    return await run_workflow_evals(store, wf_id, min_score=min_score)


@app.get("/api/executions")
def list_executions(
    workflow_id: str | None = None,
    status: str | None = None,
    trigger_type: str | None = None,
    since: str | None = None,
    limit: int = 40,
):
    return {
        "executions": store.list_executions(
            workflow_id=workflow_id or None,
            status=status or None,
            trigger_type=trigger_type or None,
            since=since or None,
            limit=limit,
        )
    }


@app.delete("/api/executions/prune")
def prune_executions_endpoint(keep: int | None = 100, older_than_days: int | None = None):
    eff_keep = None if (older_than_days is not None and keep == 100) else keep
    removed = store.prune_executions(keep=eff_keep, older_than_days=older_than_days)
    return {"pruned": removed, "kept": eff_keep, "older_than_days": older_than_days}


@app.post("/api/executions/{ex_id}/replay")
async def replay_execution_endpoint(ex_id: str):
    """E9: Replay a past execution using its original trigger payload."""
    prior_ex = store.get_execution(ex_id)
    if not prior_ex:
        raise HTTPException(status_code=404, detail="Execution not found")
    wf = store.get_workflow(prior_ex["workflow_id"])
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    run_timeout = (wf.get("settings") or {}).get("run_timeout_s")
    rec = await run_workflow(
        wf,
        store.get_secrets_map(),
        trigger_type="replay",
        trigger_payload=prior_ex.get("trigger_payload"),
        store=store,
        run_timeout_s=float(run_timeout) if run_timeout else None,
    )
    saved = store.save_execution(rec)
    if saved["status"] == "error":
        await maybe_trigger_error_workflow(store, wf, saved)
    return saved


@app.post("/api/executions/{ex_id}/cancel")
async def cancel_execution_endpoint(ex_id: str):
    cancelled = await job_queue.cancel(ex_id)
    if not cancelled:
        raise HTTPException(status_code=404, detail="Running or queued execution not found")
    return {"execution_id": ex_id, "status": "cancelled"}


@app.get("/api/executions/{ex_id}")
def get_execution(ex_id: str):
    ex = store.get_execution(ex_id)
    if not ex:
        raise HTTPException(status_code=404, detail="Execution not found")
    return ex


@app.get("/api/executions/{ex_id}/narrative")
def get_execution_narrative(ex_id: str):
    ex = store.get_execution(ex_id)
    if not ex:
        raise HTTPException(status_code=404, detail="Execution not found")
    return {"execution_id": ex_id, "narrative": build_run_narrative(ex)}


@app.get("/api/executions/{ex_id}/evidence-pack")
def download_evidence_pack_endpoint(ex_id: str):
    """Part 4: Download a self-contained auditor Evidence Pack zip with SHA-256 manifest."""
    try:
        zip_bytes, _manifest = build_evidence_pack_zip(store, ex_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Execution not found")
    return Response(
        content=zip_bytes,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="evidence_{ex_id}.zip"'},
    )


@app.post("/api/executions/{ex_id}/retry-from/{node_id}")
async def retry_from_node_endpoint(ex_id: str, node_id: str):
    """E6: Reuse saved upstream outputs and re-run from node_id using the current workflow version."""
    prior_ex = store.get_execution(ex_id)
    if not prior_ex:
        raise HTTPException(status_code=404, detail="Execution not found")
    wf = store.get_workflow(prior_ex["workflow_id"])
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    if not any(n["id"] == node_id for n in wf.get("nodes", [])):
        raise HTTPException(status_code=404, detail=f"Node '{node_id}' not found in current workflow")
    run_timeout = (wf.get("settings") or {}).get("run_timeout_s")
    rec = await run_workflow(
        wf,
        store.get_secrets_map(),
        trigger_type="retry",
        store=store,
        run_timeout_s=float(run_timeout) if run_timeout else None,
        retry_from_node_id=node_id,
        prior_node_results=prior_ex.get("node_results") or {},
    )
    saved = store.save_execution(rec)
    if saved["status"] == "error":
        await maybe_trigger_error_workflow(store, wf, saved)
    return saved


@app.post("/api/executions/{ex_id}/retry")
async def retry_failed_execution_endpoint(ex_id: str):
    """E6: Auto-detect the first failed node in ex_id and retry from there."""
    prior_ex = store.get_execution(ex_id)
    if not prior_ex:
        raise HTTPException(status_code=404, detail="Execution not found")
    failed_nid = next(
        (nid for nid, r in (prior_ex.get("node_results") or {}).items() if r.get("status") == "error"),
        None,
    )
    if not failed_nid:
        raise HTTPException(status_code=400, detail="Execution has no failed node to retry from")
    return await retry_from_node_endpoint(ex_id, failed_nid)


@app.get("/api/waits")
def list_pending_waits(status: str = "pending"):
    return {"waits": store.list_waits(status=status if status != "all" else None)}


@app.get("/api/review-queue")
def list_review_queue_endpoint(workflow_id: str | None = None, status: str = "pending", overdue_only: int = 0):
    """H: Cross-workflow Review Queue with SLA timers, four-eyes vote counts, and filters."""
    waits = store.list_waits(status=status if status != "all" else None)
    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")
    out = []
    for w in waits:
        if workflow_id and w["workflow_id"] != workflow_id:
            continue
        votes = store.list_approval_votes(w["token"])
        approved_cnt = sum(1 for v in votes if v["decision"] == "approved")
        overdue = bool(w.get("sla_due_at") and w["status"] == "pending" and w["sla_due_at"] <= now_iso)
        if overdue_only and not overdue:
            continue
        out.append(
            {
                **w,
                "votes": votes,
                "approvals_received": approved_cnt,
                "overdue": overdue,
                "approve_url": f"/approve/{w['execution_id']}/{w['token']}",
            }
        )
    return {"items": out, "count": len(out)}


@app.get("/api/review-queue/corrections")
def list_extraction_corrections_endpoint(workflow_id: str | None = None, limit: int = 100):
    """H: Stored field corrections from Edit-Before-Approve for extraction accuracy measurement."""
    return {"corrections": store.list_extraction_corrections(workflow_id=workflow_id or None, limit=limit)}


@app.get("/review-queue", response_class=HTMLResponse)
def review_queue_page(workflow_id: str | None = None):
    """H: Filterable cross-workflow Human Review Queue dashboard."""
    q = list_review_queue_endpoint(workflow_id=workflow_id, status="pending")
    rows_html = []
    for item in q["items"]:
        sla = item.get("sla_due_at") or "—"
        badge = "<span style='color:#f87171;font-weight:700;'>OVERDUE</span>" if item["overdue"] else "<span style='color:#4ade80;'>On Track</span>"
        rows_html.append(
            f"<tr><td><strong>{html.escape(item.get('title') or 'Review')}</strong><br>"
            f"<small style='color:#94a3b8;'>{html.escape(item.get('summary') or '')}</small></td>"
            f"<td><code>{html.escape(item['workflow_id'])}</code></td>"
            f"<td>{item['approvals_received']} / {item['required_approvers']}</td>"
            f"<td>{html.escape(sla)} · {badge}</td>"
            f"<td><a href='{html.escape(item['approve_url'])}' style='color:#fbbf24;font-weight:700;'>Review &amp; Decide →</a></td></tr>"
        )
    body_rows = "".join(rows_html) or "<tr><td colspan='5' style='color:#94a3b8;text-align:center;padding:24px;'>No pending approvals in queue.</td></tr>"
    return HTMLResponse(
        f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"/>
<title>FlowForge — Review Queue</title>
<style>
  body{{margin:0;background:#090d16;color:#f1f5f9;font-family:Inter,system-ui,sans-serif;padding:28px;max-width:1040px;margin:auto;}}
  h1{{margin:0 0 6px;color:#fbbf24;}} table{{width:100%;border-collapse:collapse;margin-top:16px;background:#0e1525;border-radius:10px;overflow:hidden;}}
  th,td{{text-align:left;padding:10px 12px;border-bottom:1px solid rgba(148,163,184,.14);font-size:13px;}}
  th{{color:#94a3b8;font-size:11px;text-transform:uppercase;letter-spacing:.06em;}} a{{color:#fbbf24;}}
</style></head><body>
<h1>Human Review Queue ({q['count']} pending)</h1>
<p><a href="/">← Back to FlowForge Studio</a> · <a href="/api/review-queue/corrections">Extraction Corrections JSON</a></p>
<table><thead><tr><th>Item</th><th>Workflow</th><th>Votes</th><th>SLA</th><th>Action</th></tr></thead>
<tbody>{body_rows}</tbody></table></body></html>"""
    )


def _render_wait_html(wait_rec: dict[str, Any]) -> str:
    is_approval = wait_rec["node_type"] == "human_approval"
    title = html.escape(wait_rec.get("title") or ("Approval Required" if is_approval else "Resume Workflow"))
    summary = html.escape(wait_rec.get("summary") or "")
    items = wait_rec.get("items") or []
    items_pretty = html.escape(json.dumps(items, indent=2))
    action = f"/resume/{wait_rec['execution_id']}/{wait_rec['token']}"
    votes = store.list_approval_votes(wait_rec["token"])
    req_n = int(wait_rec.get("required_approvers") or 1)
    vote_banner = ""
    if is_approval and (req_n > 1 or votes):
        vote_banner = f"<p style='color:#fbbf24;font-size:12px;'>Four-Eyes Status: {sum(1 for v in votes if v['decision']=='approved')} / {req_n} distinct approvals received.</p>"

    plan_html = ""
    if is_approval:
        first_it = items[0] if items and isinstance(items[0], dict) else {}
        ap = first_it.get("agent_plan") if isinstance(first_it.get("agent_plan"), dict) else None
        if ap:
            ap_tool = html.escape(str(ap.get("tool") or ""))
            ap_rationale = html.escape(str(ap.get("rationale") or ""))
            ap_args = html.escape(json.dumps(ap.get("arguments") or {}, indent=2, sort_keys=True))
            ap_hash = html.escape(str(ap.get("plan_hash") or ""))
            plan_html = (
                "<div style='border:1px solid rgba(245,158,11,.6);background:rgba(245,158,11,.08);border-radius:10px;padding:12px;margin-bottom:14px;'>"
                "<div style='font-size:11px;font-weight:700;color:#fbbf24;text-transform:uppercase;letter-spacing:.08em;margin-bottom:6px;'>Agent Action Plan (Exact Execution Contract)</div>"
                f"<div style='font-size:13px;margin-bottom:4px;'><strong>Tool:</strong> <code>{ap_tool}</code></div>"
                f"<div style='font-size:12.5px;color:#e2e8f0;margin-bottom:6px;'><strong>Rationale:</strong> {ap_rationale}</div>"
                f"<div style='font-size:11.5px;color:#94a3b8;margin-bottom:4px;'><strong>Arguments:</strong></div>"
                f"<pre style='margin:0 0 6px 0;'>{ap_args}</pre>"
                f"<div style='font-size:10.5px;color:#94a3b8;'><strong>Plan SHA-256:</strong> <code>{ap_hash}</code></div>"
                "</div>"
            )
    edit_html = ""
    if is_approval:
        first_it = items[0] if items and isinstance(items[0], dict) else {}
        efields = [f.strip() for f in (wait_rec.get("editable_fields") or "").split(",") if f.strip()]
        if not efields and isinstance(first_it.get("fields"), dict):
            efields = list(first_it["fields"].keys())
        quotes = first_it.get("quotes") if isinstance(first_it.get("quotes"), dict) else {}
        if efields:
            e_inputs = []
            for ef in efields:
                cur_val = (first_it.get("fields") or {}).get(ef) if isinstance(first_it.get("fields"), dict) else first_it.get(ef, "")
                q_note = f"<div style='font-size:11px;color:#94a3b8;margin-bottom:4px;'>Source quote: <em>\"{html.escape(str(quotes[ef]))}\"</em></div>" if ef in quotes else ""
                e_inputs.append(
                    f"<label>Edit <code>{html.escape(ef)}</code></label>{q_note}"
                    f"<input name='edit__{html.escape(ef)}' type='text' value='{html.escape('' if cur_val is None else str(cur_val))}' />"
                )
            edit_html = "<div style='border:1px solid rgba(245,158,11,.28);border-radius:9px;padding:10px;margin-bottom:12px;'>" + "".join(e_inputs) + "</div>"
        fields_html = f"""
          {edit_html}
          <label>Your Name</label>
          <input name="approver" type="text" placeholder="e.g. Finance Reviewer" required />
          <label>Comment / Rationale</label>
          <textarea name="comment" placeholder="Optional approval or rejection rationale..."></textarea>
          <div class="btns">
            <button type="submit" name="decision" value="approved" class="btn-ok">✓ Approve &amp; Continue</button>
            <button type="submit" name="decision" value="rejected" class="btn-no">✕ Reject</button>
          </div>"""
    else:
        fields = [f.strip() for f in (wait_rec.get("form_fields") or "comment").split(",") if f.strip()]
        inputs = "".join(
            f'<label>{html.escape(f)}</label><input name="{html.escape(f)}" type="text" placeholder="Enter {html.escape(f)}" />'
            for f in fields
        )
        fields_html = f'{inputs}<div class="btns"><button type="submit" class="btn-ok">▶ Submit &amp; Resume</button></div>'

    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"/>
<title>FlowForge — {title}</title>
<style>
  body{{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#090d16;color:#f1f5f9;font-family:Inter,system-ui,sans-serif;padding:20px;}}
  .card{{width:560px;max-width:100%;background:#0e1525;border:1px solid rgba(245,158,11,.45);border-radius:14px;padding:24px;box-shadow:0 20px 50px rgba(0,0,0,.6);}}
  .pill{{display:inline-block;padding:3px 9px;border-radius:99px;font-size:11px;font-weight:700;background:rgba(245,158,11,.16);color:#fbbf24;text-transform:uppercase;letter-spacing:.08em;margin-bottom:10px;}}
  h1{{margin:0 0 8px;font-size:20px;}} p{{color:#94a3b8;margin:0 0 14px;line-height:1.5;}}
  pre{{background:#070b13;border:1px solid rgba(148,163,184,.18);border-radius:9px;padding:10px;font-size:11.5px;color:#cbd5e1;overflow:auto;max-height:180px;margin:0 0 16px;}}
  label{{display:block;font-size:11.5px;font-weight:600;color:#94a3b8;margin:10px 0 5px;}}
  input,textarea{{width:100%;box-sizing:border-box;background:#0a101d;color:#f1f5f9;border:1px solid rgba(148,163,184,.22);border-radius:8px;padding:9px 11px;font-size:13px;font-family:inherit;}}
  textarea{{min-height:80px;}}
  .btns{{display:flex;gap:10px;margin-top:16px;}}
  button{{flex:1;padding:10px 14px;border-radius:9px;font-weight:700;font-size:13px;cursor:pointer;border:none;}}
  .btn-ok{{background:linear-gradient(90deg,#f59e0b,#f97316);color:#090d16;}}
  .btn-no{{background:rgba(239,68,68,.16);color:#f87171;border:1px solid rgba(239,68,68,.45);}}
</style></head><body><div class="card">
  <div class="pill">FlowForge · {"Human Approval" if is_approval else "Wait / Form Resume"}</div>
  <h1>{title}</h1>
  <p>{summary}</p>{vote_banner}{plan_html}
  <pre>{items_pretty}</pre>
  <form method="POST" action="{action}">{fields_html}</form>
</div></body></html>"""


@app.get("/approve/{ex_id}/{token}", response_class=HTMLResponse)
@app.get("/resume/{ex_id}/{token}", response_class=HTMLResponse)
def get_wait_page(ex_id: str, token: str):
    w = store.get_wait(token)
    if not w or w["execution_id"] != ex_id:
        return HTMLResponse("<h2>Wait / approval link not found.</h2>", status_code=404)
    if w["status"] != "pending":
        return HTMLResponse(
            "<body style='background:#090d16;color:#f1f5f9;font-family:sans-serif;padding:40px;text-align:center;'>"
            "<h2>Already completed</h2><p>This one-time link has already been used.</p>"
            "<a href='/' style='color:#fbbf24;'>Return to FlowForge Studio</a></body>",
            status_code=409,
        )
    return HTMLResponse(_render_wait_html(w))


@app.post("/approve/{ex_id}/{token}")
@app.post("/resume/{ex_id}/{token}")
async def post_resume_wait(ex_id: str, token: str, request: Request):
    """E5 + H: Four-eyes voting, edit-before-approve accuracy tracking, and one-time resume."""
    pending = store.get_wait(token)
    if not pending or pending["execution_id"] != ex_id or pending["status"] != "pending":
        raise HTTPException(status_code=404, detail="Pending wait token not found or already consumed")

    ctype = (request.headers.get("content-type") or "").lower()
    is_html_form = "application/x-www-form-urlencoded" in ctype or "multipart/form-data" in ctype
    raw = await request.body()
    data: dict[str, Any] = {}
    if is_html_form:
        parsed_qs = parse_qs(raw.decode("utf-8", errors="replace"))
        data = {k: v[0] if len(v) == 1 else v for k, v in parsed_qs.items()}
    elif raw:
        try:
            parsed = json.loads(raw.decode("utf-8"))
            data = parsed if isinstance(parsed, dict) else {"value": parsed}
        except ValueError:
            data = {"body": raw.decode("utf-8", errors="replace")}

    if pending["node_type"] == "human_approval":
        decision = str(data.get("decision") or "approved").strip().lower()
        if decision not in ("approved", "rejected"):
            decision = "rejected" if decision in ("reject", "deny", "denied", "no", "false") else "approved"

        # Step 2: Take identity from Entra ID sign-in when authenticated; locally fall back to OS user ('local, not four-eyes').
        ident = resolve_request_identity(request, store.signing_key())
        typed_approver = str(data.get("approver") or "").strip()
        if ident["source"] == "entra_id":
            approver = ident["email"] or ident["name"]
            approver_id = ident["user_id"]
            identity_source = "entra_id"
            identity_label = "Entra ID verified"
        else:
            approver = typed_approver if typed_approver and typed_approver != "Local Approver" else ident["name"]
            approver_id = f"local:{approver.lower()}"
            identity_source = "local_os"
            identity_label = "local, not four-eyes"

        comment = str(data.get("comment") or "").strip()
        channel = str(data.get("channel") or "web").strip()
        req_n = max(1, int(pending.get("required_approvers") or 1))
        started_by = (pending.get("started_by") or "").strip().lower()

        prior_votes = store.list_approval_votes(token)
        # Maker / editor cannot approve the run (enforced across both single and multi-approver rules!)
        if decision == "approved" and started_by:
            cand_ids = {approver.lower(), approver_id.lower(), ident["email"].lower(), ident["name"].lower()} - {""}
            if started_by in cand_ids or f"local:{started_by}" in cand_ids or f"entra:{started_by}" in cand_ids:
                raise HTTPException(status_code=403, detail="Four-eyes violation: initiator cannot approve their own request")

        # Anyone who previously edited the item cannot also approve it
        if decision == "approved":
            prior_editors = {
                str(v.get("approver_id") or v.get("approver") or "").strip().lower()
                for v in prior_votes
                if v.get("edits") and v.get("decision") == "edited"
            }
            if approver_id.lower() in prior_editors or approver.lower() in prior_editors:
                raise HTTPException(status_code=403, detail="Four-eyes violation: editor cannot approve an item they edited")

        if req_n > 1:
            if not typed_approver and ident["source"] != "entra_id":
                raise HTTPException(status_code=400, detail="Distinct named approver or Entra ID sign-in is required for four-eyes approval")
            prior_ids = {
                str(v.get("approver_id") or v.get("approver") or "").strip().lower()
                for v in prior_votes
            }
            prior_names = {str(v.get("approver") or "").strip().lower() for v in prior_votes}
            if approver_id.lower() in prior_ids or approver.lower() in prior_names:
                raise HTTPException(status_code=409, detail="Duplicate vote: this person has already voted (counts once)")

        # Extract Edit-Before-Approve edits (from JSON `edits` dict or HTML form `edit__<field>`)
        edits: dict[str, Any] = dict(data.get("edits")) if isinstance(data.get("edits"), dict) else {}
        for k, v in list(data.items()):
            if k.startswith("edit__"):
                edits[k[6:]] = v

        first_it = (pending.get("items") or [{}])[0]
        item_version = compute_item_version(pending.get("items") or [])
        if edits and isinstance(first_it, dict):
            base_fields = first_it.get("fields") if isinstance(first_it.get("fields"), dict) else first_it
            for fname, new_val in edits.items():
                orig_val = base_fields.get(fname)
                if str(orig_val) != str(new_val):
                    store.record_extraction_correction(
                        execution_id=ex_id,
                        workflow_id=pending["workflow_id"],
                        field_name=fname,
                        original_value=orig_val,
                        corrected_value=new_val,
                        approver=approver,
                    )

        store.record_approval_vote(
            token=token,
            execution_id=ex_id,
            approver=approver,
            decision=decision,
            comment=comment,
            edits=edits,
            channel=channel,
            approver_id=approver_id,
            identity_source=identity_source,
            identity_label=identity_label,
            item_version=item_version,
        )
        all_votes = store.list_approval_votes(token)
        approved_votes = [v for v in all_votes if v["decision"] == "approved"]
        distinct_approvers = {str(v.get("approver_id") or v.get("approver") or "").strip().lower() for v in approved_votes}

        if decision == "approved" and len(distinct_approvers) < req_n:
            return JSONResponse(
                {
                    "status": "pending_more_approvals",
                    "execution_id": ex_id,
                    "approvals_received": len(distinct_approvers),
                    "required_approvers": req_n,
                    "identity_source": identity_source,
                    "identity_label": identity_label,
                    "item_version": item_version,
                    "votes": all_votes,
                },
                status_code=202,
            )

        merged_edits: dict[str, Any] = {}
        for v in all_votes:
            if isinstance(v.get("edits"), dict):
                merged_edits.update(v["edits"])
        data["_applied_edits"] = merged_edits
        data["_all_votes"] = all_votes

    consumed = store.consume_wait(token, ex_id)
    if not consumed:
        raise HTTPException(status_code=404, detail="Pending wait token not found or already consumed")

    saved = await _resume_consumed_wait(consumed, data)
    if is_html_form:
        return HTMLResponse(
            f"<body style='background:#090d16;color:#f1f5f9;font-family:sans-serif;padding:40px;text-align:center;'>"
            f"<h2 style='color:#4ade80;'>✓ Workflow Resumed ({html.escape(saved['status'].upper())})</h2>"
            f"<p>Execution <code>{html.escape(saved['id'])}</code> completed in {saved['duration_ms']}ms.</p>"
            f"<a href='/' style='color:#fbbf24;'>Return to FlowForge Studio</a></body>"
        )
    return saved


@app.get("/api/secrets")
def list_secrets():
    return {"secrets": store.list_secret_keys()}


@app.post("/api/secrets")
def upsert_secret(payload: SecretPayload):
    if not payload.key.strip():
        raise HTTPException(status_code=400, detail="Secret key cannot be empty")
    store.set_secret(payload.key, payload.value)
    return {"saved": payload.key.strip()}


@app.delete("/api/secrets/{key}")
def remove_secret(key: str):
    if not store.delete_secret(key):
        raise HTTPException(status_code=404, detail="Secret not found")
    return {"deleted": key}


@app.get("/api/credentials")
def list_credentials():
    return {"credentials": store.list_credentials()}


@app.post("/api/credentials")
def save_credential_endpoint(payload: CredentialPayload):
    if not payload.name.strip():
        raise HTTPException(status_code=400, detail="Credential name cannot be empty")
    if payload.kind not in VALID_CRED_KINDS:
        raise HTTPException(status_code=400, detail=f"Credential kind must be one of {sorted(VALID_CRED_KINDS)}")
    return store.save_credential(payload.name, payload.kind, payload.data, cred_id=payload.id)


@app.delete("/api/credentials/{cid}")
def delete_credential_endpoint(cid: str):
    if not store.delete_credential(cid):
        raise HTTPException(status_code=404, detail="Credential not found")
    return {"deleted": cid}


@app.post("/api/credentials/{cid}/test")
async def test_credential_endpoint(cid: str):
    """B4: Test a saved credential's configuration, optional test_url, or SMTP handshake."""
    cred = store.get_credential(cid)
    if not cred:
        raise HTTPException(status_code=404, detail="Credential not found")
    kind = cred["kind"]
    data = cred["data"] or {}
    if kind == "bearer":
        if not str(data.get("token") or "").strip():
            return {"ok": False, "detail": "Bearer token is empty"}
    elif kind == "basic":
        if not str(data.get("username") or "").strip():
            return {"ok": False, "detail": "Basic auth username is empty"}
    elif kind == "api_key_header":
        if not str(data.get("api_key") or "").strip():
            return {"ok": False, "detail": "API key value is empty"}
    elif kind == "oauth2":
        if not (data.get("access_token") or (data.get("refresh_token") and data.get("token_url"))):
            return {"ok": False, "detail": "OAuth2 needs access_token or refresh_token + token_url (or run OAuth2 sign-in)"}
    elif kind == "smtp":
        host = str(data.get("host") or "").strip()
        port = int(data.get("port") or 587)
        if not host:
            return {"ok": False, "detail": "SMTP host is empty"}
        import smtplib

        def _check_smtp():
            with smtplib.SMTP(host, port, timeout=5) as srv:
                srv.ehlo()

        try:
            await asyncio.to_thread(_check_smtp)
            return {"ok": True, "detail": f"SMTP EHLO succeeded on {host}:{port}"}
        except Exception as exc:
            return {"ok": False, "detail": f"SMTP test failed: {exc}"}

    test_url = str(data.get("test_url") or "").strip()
    if test_url:
        try:
            headers = await ff_nodes._apply_credential_headers(cred["id"], {}, store)
            async with httpx.AsyncClient(timeout=10.0) as client:
                r = await client.get(test_url, headers=headers)
            return {"ok": r.status_code < 400, "status_code": r.status_code, "detail": f"HTTP {r.status_code} from {test_url}"}
        except Exception as exc:
            return {"ok": False, "detail": f"HTTP test failed: {exc}"}
    return {"ok": True, "detail": f"{kind.upper()} credential '{cred['name']}' is valid and Fernet-encrypted."}


@app.get("/oauth/start/{cid}")
def oauth2_pkce_start(cid: str, request: Request):
    """B4: Build OAuth2 Authorization Code + PKCE (S256) consent URL."""
    cred = store.get_credential(cid)
    if not cred or cred["kind"] != "oauth2":
        raise HTTPException(status_code=404, detail="OAuth2 credential not found")
    data = cred["data"] or {}
    auth_url = str(data.get("auth_url") or "").strip()
    client_id = str(data.get("client_id") or "").strip()
    if not auth_url or not client_id:
        raise HTTPException(status_code=400, detail="OAuth2 credential requires auth_url and client_id")
    verifier = py_secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    state_tok = py_secrets.token_urlsafe(24)
    redirect_uri = str(request.url_for("oauth2_pkce_callback"))
    _oauth_pkce_pending[state_tok] = {
        "cred_id": cid,
        "code_verifier": verifier,
        "redirect_uri": redirect_uri,
        "created_at": time.time(),
    }
    params = urlencode(
        {
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "scope": str(data.get("scope") or "openid profile email offline_access"),
            "state": state_tok,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        }
    )
    sep = "&" if "?" in auth_url else "?"
    return {"authorize_url": f"{auth_url}{sep}{params}", "state": state_tok, "redirect_uri": redirect_uri}


@app.get("/oauth/callback", name="oauth2_pkce_callback", response_class=HTMLResponse)
async def oauth2_pkce_callback(code: str = "", state: str = "", error: str = ""):
    """B4: Exchange OAuth2 PKCE authorization code for encrypted access + refresh tokens."""
    if error:
        return HTMLResponse(f"<h2>OAuth2 Error</h2><p>{html.escape(error)}</p>", status_code=400)
    pending = _oauth_pkce_pending.pop(state, None)
    if not pending or not code:
        return HTMLResponse("<h2>Invalid or expired OAuth2 state</h2>", status_code=400)
    cred = store.get_credential(pending["cred_id"])
    if not cred:
        return HTMLResponse("<h2>Credential not found</h2>", status_code=404)
    data = dict(cred["data"] or {})
    token_url = str(data.get("token_url") or "").strip()
    if not token_url:
        return HTMLResponse("<h2>Credential missing token_url</h2>", status_code=400)
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.post(
            token_url,
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": pending["redirect_uri"],
                "client_id": data.get("client_id", ""),
                "client_secret": data.get("client_secret", ""),
                "code_verifier": pending["code_verifier"],
            },
        )
        resp.raise_for_status()
        tok = resp.json()
    data["access_token"] = tok.get("access_token", "")
    if tok.get("refresh_token"):
        data["refresh_token"] = tok["refresh_token"]
    if tok.get("expires_in"):
        data["expires_at"] = time.time() + float(tok["expires_in"])
    store.save_credential(cred["name"], "oauth2", data, cred_id=cred["id"])
    return HTMLResponse(
        "<body style='background:#090d16;color:#f1f5f9;font-family:sans-serif;padding:40px;text-align:center;'>"
        "<h2 style='color:#4ade80;'>✓ OAuth2 Connected</h2>"
        "<p>Tokens encrypted with Fernet and stored locally.</p>"
        "<a href='/' style='color:#fbbf24;'>Return to FlowForge Studio</a></body>"
    )


@app.api_route("/webhook/{wf_id}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
async def webhook_receiver(wf_id: str, request: Request):
    """S5 + E3 + E4: POST-only by default, durable queue (202), or custom Respond to Webhook reply."""
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")

    wh_nodes = [n for n in wf.get("nodes", []) if n.get("type") == "webhook_trigger"]
    wh_cfg = (wh_nodes[0].get("config") or {}) if wh_nodes else {}

    # S5: POST-only unless trigger explicitly allows other HTTP methods
    allowed_raw = str(wh_cfg.get("allowed_methods") or "POST").upper()
    if allowed_raw != "ANY":
        allowed_set = {m.strip() for m in allowed_raw.split(",") if m.strip()}
        if request.method.upper() not in allowed_set:
            return JSONResponse(
                {"detail": f"Method {request.method} not allowed; webhook accepts {sorted(allowed_set)}"},
                status_code=405,
                headers={"Allow": ", ".join(sorted(allowed_set))},
            )

    ctype = (request.headers.get("content-type") or "").lower()
    is_multipart = "multipart/form-data" in ctype
    raw_bytes = b"" if is_multipart else await request.body()
    secrets = store.get_secrets_map()

    # S5+: Webhook auth required by default; unauthenticated calls allowed ONLY with explicit public=true
    is_public = bool(wh_cfg.get("public", False))
    raw_secret = str(wh_cfg.get("webhook_secret") or "").strip()
    resolved_secret = str(resolve_value(raw_secret, {}, {}, secrets)).strip() if raw_secret else ""
    if resolved_secret:
        if not verify_webhook_auth(resolved_secret, request.headers, raw_bytes):
            raise HTTPException(status_code=401, detail="Invalid or missing webhook secret / HMAC-SHA256 signature")
    elif not is_public:
        raise HTTPException(
            status_code=401,
            detail="Webhook requires authentication (set webhook_secret on trigger, or explicitly set public=true)",
        )

    val_errs = validate_workflow(wf, for_run=True)
    if val_errs:
        return JSONResponse({"detail": "Workflow cannot be run: validation failed", "errors": val_errs}, status_code=422)

    pre_ex_id = f"ex_{uuid.uuid4().hex[:10]}"
    if is_multipart:
        form = await request.form()
        payload: dict[str, Any] = {}
        binaries: dict[str, Any] = {}
        for field_key, val in form.multi_items():
            if hasattr(val, "read") and hasattr(val, "filename"):
                content = await _read_upload_capped(val)
                bmeta = save_binary(
                    pre_ex_id,
                    content,
                    val.filename or f"{field_key}.bin",
                    getattr(val, "content_type", None),
                )
                prop_name = "data" if "data" not in binaries else field_key
                binaries[prop_name] = bmeta
                if field_key != prop_name:
                    binaries[field_key] = bmeta
            else:
                payload[field_key] = str(val)
        if binaries:
            payload["binary"] = binaries
    else:
        try:
            body = json.loads(raw_bytes.decode("utf-8")) if raw_bytes else {}
        except Exception:
            body = raw_bytes.decode("utf-8", errors="replace") if raw_bytes else {}
        payload = body if isinstance(body, dict) else {"body": body}
    if request.query_params:
        payload = {**dict(request.query_params), **payload}

    has_responder = any(n.get("type") == "respond_webhook" for n in wf.get("nodes", []))
    ex_id, resp_fut = job_queue.enqueue(
        wf,
        trigger_type="webhook",
        payload=payload,
        expect_webhook_response=has_responder,
        execution_id=pre_ex_id,
    )

    if not has_responder or resp_fut is None:
        # S5 + E3: Non-blocking 202 Accepted — never leaks internal node outputs!
        return JSONResponse({"execution_id": ex_id, "status": "queued"}, status_code=202)

    # E4: Wait for the workflow's Respond to Webhook node (with timeout)
    wait_timeout = min(max(float((wf.get("settings") or {}).get("webhook_timeout_s") or 30.0), 1.0), 120.0)
    try:
        spec = await asyncio.wait_for(resp_fut, timeout=wait_timeout)
    except asyncio.TimeoutError:
        return JSONResponse({"execution_id": ex_id, "status": "timeout"}, status_code=504)

    status_code = int(spec.get("status_code") or 200)
    resp_headers = {k: v for k, v in (spec.get("headers") or {}).items() if k.lower() != "content-length"}
    resp_body = spec.get("body")
    if isinstance(resp_body, (dict, list, bool, int, float)) or resp_body is None:
        return JSONResponse(resp_body, status_code=status_code, headers=resp_headers)
    return PlainTextResponse(str(resp_body), status_code=status_code, headers=resp_headers)


def _is_mcp_exposed(wf: dict[str, Any]) -> bool:
    return bool(wf.get("mcp_exposed") is True or (wf.get("settings") or {}).get("mcp_exposed") is True)


def _infer_json_type(val: Any) -> str:
    if isinstance(val, bool):
        return "boolean"
    if isinstance(val, int):
        return "integer"
    if isinstance(val, float):
        return "number"
    if isinstance(val, list):
        return "array"
    if isinstance(val, dict):
        return "object"
    return "string"


def _build_mcp_input_schema(wf: dict[str, Any]) -> dict[str, Any]:
    """Derive an MCP tool JSON Schema from E12 workflow settings.input_schema or trigger node config."""
    wf_in = (wf.get("settings") or {}).get("input_schema")
    if isinstance(wf_in, dict) and wf_in.get("type") == "object":
        return wf_in
    trig = next((n for n in (wf.get("nodes") or []) if n.get("type") in TRIGGER_TYPES), None)
    if not trig:
        return {"type": "object", "properties": {}}
    cfg = trig.get("config") or {}

    explicit = cfg.get("input_schema")
    if isinstance(explicit, str) and explicit.strip():
        try:
            explicit = json.loads(explicit)
        except ValueError:
            explicit = None
    if isinstance(explicit, dict) and explicit.get("type") == "object":
        return explicit

    raw_sample = cfg.get("sample_payload") if trig.get("type") == "webhook_trigger" else cfg.get("payload")
    parsed: Any = None
    if isinstance(raw_sample, str) and raw_sample.strip():
        try:
            parsed = json.loads(raw_sample)
        except ValueError:
            parsed = None
    elif isinstance(raw_sample, (dict, list)):
        parsed = raw_sample

    sample_obj: dict[str, Any] | None = None
    if isinstance(parsed, dict):
        sample_obj = parsed
    elif isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
        sample_obj = parsed[0]

    props: dict[str, Any] = {}
    if sample_obj:
        for k, v in sample_obj.items():
            props[str(k)] = {"type": _infer_json_type(v)}
    return {"type": "object", "properties": props}


def _extract_final_node_output(wf: dict[str, Any], saved: dict[str, Any]) -> Any:
    """Return only the terminal executed node's output, never the full execution record."""
    if saved.get("status") != "success":
        return {"status": saved.get("status"), "error": saved.get("error")}
    node_results = saved.get("node_results") or {}
    edges = wf.get("edges") or []
    sources_with_outgoing = {e.get("source") for e in edges if e.get("source")}

    executed = [
        (nid, rec)
        for nid, rec in node_results.items()
        if isinstance(rec, dict) and rec.get("status") in ("success", "pinned", "handled_error")
    ]
    if not executed:
        return {}

    # Prefer terminal (sink) nodes that executed and produced output
    terminals = [(nid, rec) for nid, rec in executed if nid not in sources_with_outgoing]
    candidates = terminals if terminals else executed
    candidates.sort(key=lambda pair: float(pair[1].get("finished_offset_ms") or 0.0))

    # Pick the last executed terminal node that actually emitted items
    chosen_rec = candidates[-1][1]
    for _nid, rec in reversed(candidates):
        flat = [it for plist in (rec.get("outputs") or {}).values() for it in plist]
        if flat:
            chosen_rec = rec
            break

    flat_out = [it for plist in (chosen_rec.get("outputs") or {}).values() for it in plist]
    if len(flat_out) == 1:
        return flat_out[0]
    return flat_out


# --- A4: Model Context Protocol (MCP) JSON-RPC 2.0 Server Endpoint ---
@app.post("/mcp")
async def mcp_server_endpoint(request: Request):
    """Expose explicitly opted-in FlowForge workflows (mcp_exposed=true) as Bearer-authenticated MCP tools."""
    expected_token = (os.getenv("FLOWFORGE_MCP_TOKEN") or "").strip()
    if not expected_token:
        return JSONResponse(
            {"detail": "MCP endpoint disabled: FLOWFORGE_MCP_TOKEN environment variable is not set"},
            status_code=401,
            headers={"WWW-Authenticate": "Bearer"},
        )
    auth = (request.headers.get("authorization") or "").strip()
    provided = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
    if not provided or not hmac.compare_digest(provided, expected_token):
        return JSONResponse(
            {"detail": "Unauthorized: invalid or missing Bearer token for /mcp"},
            status_code=401,
            headers={"WWW-Authenticate": "Bearer"},
        )

    try:
        req = await request.json()
    except Exception:
        return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}, status_code=400)

    rpc_id = req.get("id")
    method = str(req.get("method") or "")
    params = req.get("params") or {}

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": rpc_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "serverInfo": {"name": "FlowForge", "version": "1.2.0"},
                "capabilities": {"tools": {}},
            },
        }

    if method == "tools/list":
        tools: list[dict[str, Any]] = list(MCP_AUTHORING_TOOL_SPECS)
        for wf in store.list_workflows():
            if not _is_mcp_exposed(wf):
                continue
            tools.append({
                "name": wf["id"],
                "description": f"{wf['name']} — {wf.get('description') or 'FlowForge workflow'}",
                "inputSchema": _build_mcp_input_schema(wf),
            })
        return {"jsonrpc": "2.0", "id": rpc_id, "result": {"tools": tools}}

    if method == "tools/call":
        tool_name = str(params.get("name") or "").strip()
        args = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
        if tool_name in MCP_AUTHORING_TOOL_NAMES:
            res = await handle_mcp_authoring_tool(
                tool_name,
                args,
                store=store,
                extract_final_output_fn=_extract_final_node_output,
            )
            return {"jsonrpc": "2.0", "id": rpc_id, "result": res}
        wf = store.get_workflow(tool_name)
        if not wf or not _is_mcp_exposed(wf):
            return {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32602, "message": f"Workflow tool not found or not MCP-exposed: {tool_name}"}}
        val_errs = validate_workflow(wf, for_run=True)
        if val_errs:
            return {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32602, "message": "Workflow failed validation", "data": val_errs}}
        rec = await run_workflow(
            wf,
            store.get_secrets_map(),
            trigger_type="mcp",
            trigger_payload=args if args else None,
            store=store,
        )
        saved = store.save_execution(rec)
        final_output = _extract_final_node_output(wf, saved)
        return {
            "jsonrpc": "2.0",
            "id": rpc_id,
            "result": {
                "isError": saved["status"] != "success",
                "content": [{"type": "text", "text": json.dumps(final_output, indent=2)}],
            },
        }

    return {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}


# --- Part 3 (T): Hosted Form Trigger UI & Submission Endpoint ---
@app.get("/forms/{wf_id}", response_class=HTMLResponse)
def hosted_form_page(wf_id: str):
    """Render a hosted dark-amber local HTML form from the workflow's form_trigger node."""
    wf = store.get_workflow(wf_id)
    if not wf:
        return HTMLResponse("<h2>Form workflow not found</h2>", status_code=404)
    trig = next((n for n in (wf.get("nodes") or []) if n.get("type") == "form_trigger"), None)
    if not trig:
        return HTMLResponse("<h2>This workflow has no Form Trigger node</h2>", status_code=400)
    cfg = trig.get("config") or {}
    title = html.escape(str(cfg.get("title") or wf.get("name") or "Submit Form"))
    desc = html.escape(str(cfg.get("description") or ""))
    raw_fields = cfg.get("fields") or "[]"
    try:
        fields = json.loads(raw_fields) if isinstance(raw_fields, str) else list(raw_fields)
    except Exception:
        fields = []

    inputs_html: list[str] = []
    for f in fields:
        if not isinstance(f, dict):
            continue
        fname = html.escape(str(f.get("name") or "field"))
        flabel = html.escape(str(f.get("label") or fname))
        ftype = str(f.get("type") or "text").lower()
        req = "required" if f.get("required") else ""
        if ftype in ("select", "dropdown"):
            opts = "".join(
                f"<option value='{html.escape(str(o))}'>{html.escape(str(o))}</option>"
                for o in (f.get("options") or [])
            )
            ctrl = f"<select name='{fname}' {req} style='width:100%;padding:9px;border-radius:8px;background:#0b1220;color:#f1f5f9;border:1px solid #334155;'>{opts}</select>"
        elif ftype == "file":
            ctrl = f"<input type='file' name='{fname}' {req} style='width:100%;padding:8px;border-radius:8px;background:#0b1220;color:#cbd5e1;border:1px solid #334155;'/>"
        else:
            html_type = ftype if ftype in ("text", "number", "date", "email") else "text"
            step_attr = "step='any'" if html_type == "number" else ""
            ctrl = f"<input type='{html_type}' name='{fname}' {step_attr} {req} style='width:100%;padding:9px;border-radius:8px;background:#0b1220;color:#f1f5f9;border:1px solid #334155;box-sizing:border-box;'/>"
        inputs_html.append(
            f"<div style='margin-bottom:14px;'><label style='display:block;font-size:12px;color:#cbd5e1;margin-bottom:5px;font-weight:600;'>{flabel}</label>{ctrl}</div>"
        )

    fields_block = "".join(inputs_html) or "<p style='color:#94a3b8;'>No fields configured.</p>"
    page = (
        "<!doctype html><html><head><meta charset='utf-8'/>"
        f"<title>{title} — FlowForge Form</title></head>"
        "<body style='margin:0;background:#090d16;color:#f1f5f9;font-family:Inter,system-ui,sans-serif;padding:36px 20px;'>"
        "<div style='max-width:560px;margin:0 auto;background:#111827;border:1px solid #1f2937;border-radius:14px;padding:28px;'>"
        "<div style='display:flex;justify-content:space-between;align-items:center;margin-bottom:14px;'>"
        "<span style='color:#fbbf24;font-weight:700;font-size:12px;letter-spacing:.08em;text-transform:uppercase;'>FlowForge Form Trigger</span>"
        "<a href='/' style='color:#94a3b8;font-size:12px;text-decoration:none;'>← Studio</a></div>"
        f"<h1 style='margin:0 0 8px 0;font-size:22px;'>{title}</h1>"
        f"<p style='margin:0 0 20px 0;color:#94a3b8;font-size:13px;'>{desc}</p>"
        f"<form method='post' action='/forms/{html.escape(wf_id)}' enctype='multipart/form-data'>"
        f"{fields_block}"
        "<button type='submit' style='width:100%;padding:11px;border:none;border-radius:8px;background:#f59e0b;color:#090d16;font-weight:700;cursor:pointer;font-size:14px;'>Submit & Run Workflow</button>"
        "</form></div></body></html>"
    )
    return HTMLResponse(page)


def _max_upload_bytes() -> int:
    rules = load_policies().get("rules") or {}
    mb = float(rules.get("max_upload_mb", 25) or 25)
    return max(1024, int(mb * 1024 * 1024))


async def _read_upload_capped(upload_obj: Any, max_bytes: int | None = None) -> bytes:
    """Read an UploadFile in 64 KB chunks and reject files above max_upload_mb with HTTP 413."""
    limit = max_bytes if max_bytes is not None else _max_upload_bytes()
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = await upload_obj.read(65536)
        if not chunk:
            break
        total += len(chunk)
        if total > limit:
            raise HTTPException(
                status_code=413,
                detail=f"Uploaded file '{getattr(upload_obj, 'filename', 'upload')}' exceeds maximum size limit ({limit // (1024 * 1024)} MB)",
            )
        chunks.append(chunk)
    return b"".join(chunks)


@app.post("/forms/{wf_id}")
async def submit_hosted_form(wf_id: str, request: Request):
    """Accept form submission (multipart/form-data with optional files, urlencoded, or JSON) and execute workflow."""
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    trig = next((n for n in (wf.get("nodes") or []) if n.get("type") == "form_trigger"), None)
    if not trig:
        raise HTTPException(status_code=400, detail="Workflow has no form_trigger node")
    val_errs = validate_workflow(wf, for_run=True)
    if val_errs:
        return JSONResponse({"detail": "Workflow validation failed", "errors": val_errs}, status_code=422)

    pre_ex_id = f"ex_{uuid.uuid4().hex[:10]}"
    ctype = (request.headers.get("content-type") or "").lower()
    payload: dict[str, Any] = {}
    if "application/json" in ctype:
        body = await request.json()
        payload = body if isinstance(body, dict) else {"value": body}
    else:
        form = await request.form()
        binaries: dict[str, Any] = {}
        for field_key, val in form.multi_items():
            if hasattr(val, "read") and hasattr(val, "filename"):
                content = await _read_upload_capped(val)
                if content or val.filename:
                    bmeta = save_binary(
                        pre_ex_id,
                        content,
                        val.filename or f"{field_key}.bin",
                        getattr(val, "content_type", None),
                    )
                    prop_name = "data" if "data" not in binaries else field_key
                    binaries[prop_name] = bmeta
                    if field_key != prop_name:
                        binaries[field_key] = bmeta
            else:
                payload[field_key] = str(val)
        if binaries:
            payload["binary"] = binaries

    rec = await run_workflow(
        wf,
        store.get_secrets_map(),
        trigger_type="form",
        trigger_payload=payload,
        store=store,
        execution_id=pre_ex_id,
    )
    saved = store.save_execution(rec)
    final_output = _extract_final_node_output(wf, saved)
    accept = (request.headers.get("accept") or "").lower()
    if "application/json" in accept or "application/json" in ctype:
        return {"execution_id": saved["id"], "status": saved["status"], "result": final_output}
    pretty = html.escape(json.dumps(final_output, indent=2))
    return HTMLResponse(
        "<!doctype html><html><body style='background:#090d16;color:#f1f5f9;font-family:Inter,sans-serif;padding:36px;'>"
        "<div style='max-width:640px;margin:0 auto;background:#111827;border:1px solid #1f2937;border-radius:12px;padding:24px;'>"
        f"<h2 style='color:#4ade80;margin-top:0;'>✓ Submitted ({html.escape(saved['status'])})</h2>"
        f"<p style='color:#94a3b8;font-size:13px;'>Execution ID: <code>{html.escape(saved['id'])}</code></p>"
        f"<pre style='background:#0b1220;padding:14px;border-radius:8px;overflow:auto;font-size:12px;'>{pretty}</pre>"
        f"<a href='/forms/{html.escape(wf_id)}' style='color:#fbbf24;font-size:13px;'>Submit another response</a> · "
        "<a href='/' style='color:#94a3b8;font-size:13px;'>Back to Studio</a>"
        "</div></body></html>"
    )


# --- Part 3 (T): Hosted Chat Trigger UI & API ---
@app.get("/chat/{wf_id}", response_class=HTMLResponse)
def hosted_chat_page(wf_id: str):
    """Render a local dark-amber chat page connected to a chat_trigger workflow with session memory."""
    wf = store.get_workflow(wf_id)
    if not wf:
        return HTMLResponse("<h2>Chat workflow not found</h2>", status_code=404)
    trig = next((n for n in (wf.get("nodes") or []) if n.get("type") == "chat_trigger"), None)
    if not trig:
        return HTMLResponse("<h2>This workflow has no Chat Trigger node</h2>", status_code=400)
    cfg = trig.get("config") or {}
    title = html.escape(str(cfg.get("title") or wf.get("name") or "FlowForge Chat"))
    welcome = html.escape(str(cfg.get("welcome_message") or "Send a message to start."))
    safe_wf = html.escape(wf_id)
    page = (
        "<!doctype html><html><head><meta charset='utf-8'/>"
        f"<title>{title} — FlowForge Chat</title></head>"
        "<body style='margin:0;background:#090d16;color:#f1f5f9;font-family:Inter,system-ui,sans-serif;padding:28px 18px;'>"
        "<div style='max-width:720px;margin:0 auto;background:#111827;border:1px solid #1f2937;border-radius:14px;padding:22px;'>"
        "<div style='display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;'>"
        f"<h1 style='margin:0;font-size:19px;color:#fbbf24;'>💬 {title}</h1>"
        "<a href='/' style='color:#94a3b8;font-size:12px;text-decoration:none;'>← Studio</a></div>"
        f"<div id='log' style='min-height:280px;max-height:460px;overflow:auto;background:#0b1220;border:1px solid #1e293b;border-radius:10px;padding:14px;margin-bottom:14px;font-size:13px;'>"
        f"<div style='color:#94a3b8;margin-bottom:10px;'>{welcome}</div></div>"
        "<form id='f' style='display:flex;gap:8px;'>"
        "<input id='msg' placeholder='Type a message…' required style='flex:1;padding:10px;border-radius:8px;background:#0b1220;color:#f1f5f9;border:1px solid #334155;'/>"
        "<button type='submit' style='padding:10px 18px;border:none;border-radius:8px;background:#f59e0b;color:#090d16;font-weight:700;cursor:pointer;'>Send</button>"
        "</form></div>"
        "<script>"
        "const sid='chat_'+Math.random().toString(36).slice(2,10);"
        "document.getElementById('f').addEventListener('submit',async(e)=>{"
        "e.preventDefault();const inp=document.getElementById('msg');const text=inp.value.trim();if(!text)return;inp.value='';"
        "const log=document.getElementById('log');log.innerHTML+='<div style=\"margin:8px 0;color:#fbbf24;\"><b>You:</b> '+text.replace(/</g,'&lt;')+'</div>';"
        f"const r=await fetch('/api/chat/{safe_wf}',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{message:text,session_id:sid}})}});"
        "const d=await r.json();const rep=typeof d.reply==='string'?d.reply:JSON.stringify(d.reply);"
        "log.innerHTML+='<div style=\"margin:8px 0;color:#e2e8f0;\"><b>Assistant:</b> '+rep.replace(/</g,'&lt;')+'</div>';log.scrollTop=log.scrollHeight;});"
        "</script></body></html>"
    )
    return HTMLResponse(page)


class ChatMessageIn(BaseModel):
    message: str
    session_id: str = "default_chat"


@app.post("/api/chat/{wf_id}")
async def chat_trigger_api(wf_id: str, body: ChatMessageIn):
    """Run a chat_trigger workflow with {message, session_id} and return the terminal reply."""
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    trig = next((n for n in (wf.get("nodes") or []) if n.get("type") == "chat_trigger"), None)
    if not trig:
        raise HTTPException(status_code=400, detail="Workflow has no chat_trigger node")
    val_errs = validate_workflow(wf, for_run=True)
    if val_errs:
        return JSONResponse({"detail": "Workflow validation failed", "errors": val_errs}, status_code=422)
    rec = await run_workflow(
        wf,
        store.get_secrets_map(),
        trigger_type="chat",
        trigger_payload={"message": body.message, "session_id": body.session_id},
        store=store,
    )
    saved = store.save_execution(rec)
    final_out = _extract_final_node_output(wf, saved)
    reply: Any = final_out
    if isinstance(final_out, dict):
        reply = final_out.get("answer") or final_out.get("response") or final_out.get("reply") or final_out.get("message") or final_out
    return {"execution_id": saved["id"], "status": saved["status"], "session_id": body.session_id, "reply": reply}


# --- Part 3 (O) & Part 4 (Value Meter / Control Mapping): Operations Metrics & Opportunity Tracker ---
@app.get("/api/metrics")
def get_operations_metrics():
    return compute_operations_metrics(store)


@app.get("/api/metrics/opportunity-tracker.csv")
def download_opportunity_tracker_csv():
    csv_text = export_opportunity_tracker_csv(store)
    return PlainTextResponse(
        csv_text,
        media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="flowforge-opportunity-tracker.csv"'},
    )


@app.get("/metrics", response_class=HTMLResponse)
def operations_metrics_page():
    """Operations Metrics, Value Meter & Control Register dashboard."""
    m = compute_operations_metrics(store)
    t = m["totals"]
    rows_html: list[str] = []
    for row in m["by_workflow"]:
        ctrls = ", ".join(html.escape(c) for c in (row.get("controls") or [])) or "—"
        wf_name = html.escape(str(row.get("workflow_name") or row.get("workflow_id")))
        rows_html.append(
            "<tr style='border-top:1px solid #1e293b;'>"
            f"<td style='padding:10px 12px;font-weight:600;'>{wf_name}</td>"
            f"<td style='padding:10px 12px;'>{row['runs']}</td>"
            f"<td style='padding:10px 12px;color:#f87171;'>{row['failures']}</td>"
            f"<td style='padding:10px 12px;'>{row['p50_ms']} / {row['p95_ms']} ms</td>"
            f"<td style='padding:10px 12px;color:#4ade80;'>{row['hours_saved']} h</td>"
            f"<td style='padding:10px 12px;'>${row['ai_cost_usd']:.4f}</td>"
            f"<td style='padding:10px 12px;font-size:11px;color:#fbbf24;'>{ctrls}</td>"
            "</tr>"
        )
    table_body = "".join(rows_html)
    page = (
        "<!doctype html><html><head><meta charset='utf-8'/><title>Operations Metrics — FlowForge</title></head>"
        "<body style='margin:0;background:#090d16;color:#f1f5f9;font-family:Inter,system-ui,sans-serif;padding:28px;'>"
        "<div style='max-width:1100px;margin:0 auto;'>"
        "<div style='display:flex;justify-content:space-between;align-items:center;margin-bottom:20px;'>"
        "<div><h1 style='margin:0;font-size:22px;color:#fbbf24;'>📊 Operations Metrics & Control Mapping</h1>"
        "<p style='margin:4px 0 0 0;color:#94a3b8;font-size:13px;'>p50/p95 latency, reliability, hours saved, AI cost, and governance control coverage.</p></div>"
        "<div style='display:flex;gap:10px;'>"
        "<a href='/api/metrics/opportunity-tracker.csv' style='padding:9px 14px;border-radius:8px;background:#f59e0b;color:#090d16;font-weight:700;text-decoration:none;font-size:13px;'>⬇ Export Opportunity Tracker CSV</a>"
        "<a href='/' style='padding:9px 14px;border-radius:8px;background:#1e293b;color:#f1f5f9;text-decoration:none;font-size:13px;'>← Studio</a></div></div>"
        "<div style='display:grid;grid-template-columns:repeat(5,1fr);gap:12px;margin-bottom:20px;'>"
        f"<div style='background:#111827;border:1px solid #1f2937;border-radius:10px;padding:14px;'><div style='font-size:11px;color:#94a3b8;'>TOTAL RUNS</div><div style='font-size:24px;font-weight:700;'>{t['runs']}</div></div>"
        f"<div style='background:#111827;border:1px solid #1f2937;border-radius:10px;padding:14px;'><div style='font-size:11px;color:#94a3b8;'>FAILURES</div><div style='font-size:24px;font-weight:700;color:#f87171;'>{t['failures']}</div></div>"
        f"<div style='background:#111827;border:1px solid #1f2937;border-radius:10px;padding:14px;'><div style='font-size:11px;color:#94a3b8;'>P50 / P95</div><div style='font-size:20px;font-weight:700;'>{t['p50_ms']} / {t['p95_ms']} ms</div></div>"
        f"<div style='background:#111827;border:1px solid #1f2937;border-radius:10px;padding:14px;'><div style='font-size:11px;color:#94a3b8;'>HOURS SAVED</div><div style='font-size:24px;font-weight:700;color:#4ade80;'>{t['hours_saved']} h</div></div>"
        f"<div style='background:#111827;border:1px solid #1f2937;border-radius:10px;padding:14px;'><div style='font-size:11px;color:#94a3b8;'>AI COST</div><div style='font-size:24px;font-weight:700;'>${t['ai_cost_usd']:.4f}</div></div>"
        "</div>"
        "<table style='width:100%;border-collapse:collapse;background:#111827;border:1px solid #1f2937;border-radius:10px;overflow:hidden;font-size:13px;'>"
        "<thead><tr style='background:#0f172a;text-align:left;color:#94a3b8;font-size:11px;text-transform:uppercase;'>"
        "<th style='padding:10px 12px;'>Workflow</th><th style='padding:10px 12px;'>Runs</th><th style='padding:10px 12px;'>Fails</th>"
        "<th style='padding:10px 12px;'>p50 / p95</th><th style='padding:10px 12px;'>Hours Saved</th><th style='padding:10px 12px;'>AI Cost</th><th style='padding:10px 12px;'>Controls</th></tr></thead>"
        f"<tbody>{table_body}</tbody></table></div></body></html>"
    )
    return HTMLResponse(page)


# --- E15: Workflow Backfills ---
class BackfillIn(BaseModel):
    start_date: str
    end_date: str
    step: str = "daily"
    parallel: bool = False
    max_concurrency: int = 4
    payload: dict[str, Any] | None = None
    simulate: bool = False
    env: str | None = None


@app.post("/api/workflows/{wf_id}/backfill")
async def backfill_workflow_endpoint(wf_id: str, body: BackfillIn):
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    val_errs = validate_workflow(wf, for_run=True)
    if val_errs:
        return JSONResponse({"detail": "Workflow validation failed", "errors": val_errs}, status_code=422)
    try:
        return await run_workflow_backfill(
            wf,
            store,
            body.start_date,
            body.end_date,
            step=body.step,
            parallel=body.parallel,
            max_concurrency=body.max_concurrency,
            payload=body.payload,
            simulate=body.simulate,
            env=body.env,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


# --- E16: Environments & Variables ($vars) ---
class EnvVarIn(BaseModel):
    env: str = "dev"
    key: str
    value: str


@app.get("/api/vars")
def list_env_vars(env: str | None = None):
    return {"vars": store.list_vars(env)}


@app.put("/api/vars")
def upsert_env_var(body: EnvVarIn):
    try:
        return store.set_var(body.env, body.key, body.value)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.delete("/api/vars/{env}/{key}")
def remove_env_var(env: str, key: str):
    if not store.delete_var(env, key):
        raise HTTPException(status_code=404, detail="Variable not found")
    return {"deleted": True, "env": env, "key": key}


# --- E17: Parameterized Workflow Templates ---
class TemplateCreateIn(BaseModel):
    id: str | None = None
    name: str
    description: str = ""
    parameters: list[dict[str, Any]] = []
    workflow: dict[str, Any]


class TemplateInstantiateIn(BaseModel):
    values: dict[str, Any] = {}
    name: str | None = None
    save: bool = True


@app.get("/api/templates")
def list_templates_endpoint():
    return {"templates": store.list_templates()}


@app.post("/api/templates")
def create_template_endpoint(body: TemplateCreateIn):
    return store.save_template(
        body.name,
        body.workflow,
        body.parameters,
        description=body.description,
        template_id=body.id,
    )


@app.delete("/api/templates/{tpl_id}")
def delete_template_endpoint(tpl_id: str):
    if not store.delete_template(tpl_id):
        raise HTTPException(status_code=404, detail="Template not found")
    return {"deleted": True, "id": tpl_id}


@app.post("/api/templates/{tpl_id}/instantiate")
def instantiate_template_endpoint(tpl_id: str, body: TemplateInstantiateIn):
    tpl = store.get_template(tpl_id)
    if not tpl:
        raise HTTPException(status_code=404, detail="Template not found")
    try:
        wf = instantiate_template(tpl, body.values, new_name=body.name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    errs = validate_workflow(wf, for_run=False, store=store)
    if errs:
        return JSONResponse({"detail": "Instantiated workflow failed validation", "errors": errs}, status_code=422)
    if body.save:
        wf = store.save_workflow(wf)
    return {"workflow": wf, "saved": body.save}


# --- Part 4 Model Governance: Prompt Registry (Gated by Workflow Evals; Fix 4) ---
class PromptCreateIn(BaseModel):
    name: str
    system_prompt: str = ""
    user_prompt: str
    eval_workflow_id: str = ""
    min_score: float = 1.0
    force_unevaluated: bool = False
    forced_by: str = ""


class PromptPublishIn(BaseModel):
    eval_workflow_id: str = ""
    min_score: float = 1.0
    force_unevaluated: bool = False
    forced_by: str = ""


@app.get("/api/prompts")
def list_prompts_endpoint(name: str | None = None):
    return {"prompts": store.list_prompts(name)}


@app.post("/api/prompts")
async def publish_prompt_version_endpoint(body: PromptCreateIn):
    eval_wf = body.eval_workflow_id.strip()
    eval_score: float | None = None
    eval_report: dict[str, Any] | None = None
    status = "draft"
    unevaluated = False
    forced_by = ""

    if eval_wf:
        eval_report = await run_workflow_evals(store, eval_wf, min_score=float(body.min_score))
        eval_score = float(eval_report["score"])
        if not eval_report["gate_passed"]:
            return JSONResponse(
                {
                    "detail": f"Prompt publication blocked: eval score {eval_score} < min_score {body.min_score}",
                    "eval_report": eval_report,
                },
                status_code=422,
            )
        status = "active"
    elif body.force_unevaluated:
        status = "active"
        unevaluated = True
        forced_by = (body.forced_by or "local_user").strip()

    try:
        saved = store.save_prompt_version(
            body.name,
            body.system_prompt,
            body.user_prompt,
            eval_workflow_id=eval_wf,
            eval_score=eval_score,
            status=status,
            unevaluated=unevaluated,
            forced_by=forced_by,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return {"prompt": saved, "eval_report": eval_report}


@app.post("/api/prompts/{prompt_id}/publish")
async def promote_draft_prompt_endpoint(prompt_id: str, body: PromptPublishIn):
    existing = store.get_prompt_by_id(prompt_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Prompt version not found")
    eval_wf = body.eval_workflow_id.strip()
    eval_score: float | None = None
    eval_report: dict[str, Any] | None = None
    unevaluated = False
    forced_by = ""

    if eval_wf:
        eval_report = await run_workflow_evals(store, eval_wf, min_score=float(body.min_score))
        eval_score = float(eval_report["score"])
        if not eval_report["gate_passed"]:
            return JSONResponse(
                {
                    "detail": f"Prompt publication blocked: eval score {eval_score} < min_score {body.min_score}",
                    "eval_report": eval_report,
                },
                status_code=422,
            )
    elif body.force_unevaluated:
        unevaluated = True
        forced_by = (body.forced_by or "local_user").strip()
    else:
        return JSONResponse(
            {"detail": "Cannot publish prompt without eval_workflow_id (or explicit force_unevaluated=true)."},
            status_code=422,
        )

    promoted = store.promote_prompt_version(
        prompt_id,
        eval_workflow_id=eval_wf,
        eval_score=eval_score,
        unevaluated=unevaluated,
        forced_by=forced_by,
    )
    return {"prompt": promoted, "eval_report": eval_report}


# --- Step 2: Microsoft Entra ID SSO & Current Identity ---
_entra_pkce_pending: dict[str, dict[str, Any]] = {}


@app.get("/api/auth/me")
def get_current_identity_endpoint(request: Request):
    ident = resolve_request_identity(request, store.signing_key())
    return {**ident, "entra_configured": is_entra_configured()}


@app.get("/auth/entra/login")
def entra_login_start():
    if not is_entra_configured():
        return JSONResponse(
            {
                "detail": "Microsoft Entra ID SSO is not configured locally. Set FLOWFORGE_ENTRA_TENANT_ID and FLOWFORGE_ENTRA_CLIENT_ID.",
                "local_fallback": "local, not four-eyes",
            },
            status_code=501,
        )
    verifier = py_secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    state_tok = py_secrets.token_urlsafe(24)
    _entra_pkce_pending[state_tok] = {"verifier": verifier, "created_at": time.time()}
    url = build_entra_authorize_url(state_tok, challenge)
    return JSONResponse({"authorize_url": url, "state": state_tok})


@app.get("/auth/entra/callback")
async def entra_login_callback(code: str = "", state: str = "", error: str = ""):
    if error:
        raise HTTPException(status_code=400, detail=f"Entra ID error: {error}")
    pending = _entra_pkce_pending.pop(state, None)
    if not pending or not code:
        raise HTTPException(status_code=400, detail="Invalid or expired Entra ID OIDC state")
    cfg = entra_config()
    token_url = f"https://login.microsoftonline.com/{cfg['tenant_id']}/oauth2/v2.0/token"
    async with httpx.AsyncClient(timeout=20.0) as client:
        r = await client.post(
            token_url,
            data={
                "grant_type": "authorization_code",
                "client_id": cfg["client_id"],
                "client_secret": cfg["client_secret"],
                "code": code,
                "redirect_uri": cfg["redirect_uri"],
                "code_verifier": pending["verifier"],
            },
        )
        r.raise_for_status()
        tok = r.json()
    id_tok = str(tok.get("id_token") or "")
    parts = id_tok.split(".")
    if len(parts) < 2:
        raise HTTPException(status_code=400, detail="Invalid id_token returned by Entra ID")
    pad = "=" * (-len(parts[1]) % 4)
    claims = json.loads(base64.urlsafe_b64decode(parts[1] + pad).decode("utf-8"))
    email = str(claims.get("preferred_username") or claims.get("email") or "").strip().lower()
    name = str(claims.get("name") or email).strip()
    oid = str(claims.get("oid") or claims.get("sub") or email).strip()
    signed = create_signed_session_token(store.signing_key(), email=email, name=name, oid=oid)
    resp = HTMLResponse(
        f"<body style='background:#090d16;color:#f1f5f9;font-family:sans-serif;padding:40px;text-align:center;'>"
        f"<h2 style='color:#4ade80;'>✓ Signed in via Microsoft Entra ID</h2>"
        f"<p>{html.escape(name)} ({html.escape(email)})</p>"
        f"<a href='/' style='color:#fbbf24;'>Return to FlowForge Studio</a></body>"
    )
    resp.set_cookie(SESSION_COOKIE_NAME, signed, httponly=True, samesite="lax")
    return resp


# --- Step 4: Export Workflow as Databricks Notebook Job ---
@app.get("/api/workflows/{wf_id}/export-databricks")
def export_workflow_databricks_endpoint(wf_id: str, secret_scope: str = "flowforge"):
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    code = export_workflow_to_databricks(wf, secret_scope=secret_scope)
    return PlainTextResponse(
        code,
        media_type="text/x-python",
        headers={"Content-Disposition": f'attachment; filename="{wf_id}_databricks_job.py"'},
    )


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("FLOWFORGE_PORT", "8600"))
    uvicorn.run("server:app", host="127.0.0.1", port=port, reload=False)
