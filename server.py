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
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import flowforge.nodes as ff_nodes
from flowforge.binary import resolve_binary_ref, save_binary
from flowforge.diffing import diff_workflow_versions
from flowforge.drafter import draft_workflow_from_prompt
from flowforge.engine import TRIGGER_TYPES, maybe_trigger_error_workflow, run_single_node, run_workflow
from flowforge.evals import run_workflow_evals
from flowforge.exporter import export_workflow_to_python
from flowforge.expressions import ExpressionError, resolve_value
from flowforge.importer import import_n8n_workflow
from flowforge.linter import lint_workflow
from flowforge.mcp_authoring import MCP_AUTHORING_TOOL_NAMES, MCP_AUTHORING_TOOL_SPECS, handle_mcp_authoring_tool
from flowforge.narrative import build_run_narrative
from flowforge.openapi_gen import generate_openapi_nodes, load_openapi_spec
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
    """Check whether a schedule_trigger (5-field cron or interval_seconds) is due."""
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
        enriched = [
            {
                **it,
                "approval_decision": decision,
                "approval_comment": comment,
                "approver": approver,
                "approved_at": now_iso,
            }
            for it in waiting_items
        ]
        resume_outputs = {decision: enriched}
        resume_meta = {"decision": decision, "approver": approver, "comment": comment, "approved_at": now_iso}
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
    errs = validate_workflow(raw, for_run=False)
    return {"valid": len(errs) == 0, "errors": errs}


@app.post("/api/workflows")
def create_workflow(payload: WorkflowPayload):
    data = payload.model_dump()
    errs = validate_workflow(data, for_run=False)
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
    errs = validate_workflow(data, for_run=False)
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
    try:
        body = await request.json()
        if isinstance(body, dict):
            trigger_payload = _resolve_run_with_payload(body)
            simulate = bool(body.get("simulate", False))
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


def _render_wait_html(wait_rec: dict[str, Any]) -> str:
    is_approval = wait_rec["node_type"] == "human_approval"
    title = html.escape(wait_rec.get("title") or ("Approval Required" if is_approval else "Resume Workflow"))
    summary = html.escape(wait_rec.get("summary") or "")
    items_pretty = html.escape(json.dumps(wait_rec.get("items") or [], indent=2))
    action = f"/resume/{wait_rec['execution_id']}/{wait_rec['token']}"
    if is_approval:
        fields_html = """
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
  .card{{width:540px;max-width:100%;background:#0e1525;border:1px solid rgba(245,158,11,.45);border-radius:14px;padding:24px;box-shadow:0 20px 50px rgba(0,0,0,.6);}}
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
  <p>{summary}</p>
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
    """E5: Consume one-time resume/approval token and finish the paused execution."""
    consumed = store.consume_wait(token, ex_id)
    if not consumed:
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
                content = await val.read()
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
    """Derive an MCP tool JSON Schema from the workflow's trigger node configuration."""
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


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("FLOWFORGE_PORT", "8600"))
    uvicorn.run("server:app", host="127.0.0.1", port=port, reload=False)
