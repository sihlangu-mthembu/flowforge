"""FlowForge — FastAPI server, Host/Origin guard (S1), SSE runner, durable job queue (E3), webhook auth & E4 responses."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from croniter import croniter
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import flowforge.nodes as ff_nodes
from flowforge.engine import TRIGGER_TYPES, run_single_node, run_workflow
from flowforge.expressions import ExpressionError, resolve_value
from flowforge.importer import import_n8n_workflow
from flowforge.queue import JobQueue
from flowforge.seed import seed_if_empty
from flowforge.storage import DEFAULT_DB, Store

STATIC_DIR = Path(__file__).resolve().parent / "static"
store = Store(Path(os.getenv("FLOWFORGE_DB", str(DEFAULT_DB))))
seed_if_empty(store)
job_queue = JobQueue(lambda: store)

_last_scheduled: dict[str, float] = {}
VALID_CRED_KINDS = {"bearer", "basic", "api_key_header", "oauth2"}
ALLOWED_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1", "[::1]", "testserver"}
STATE_CHANGING_METHODS = {"POST", "PUT", "PATCH", "DELETE"}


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


async def _scheduler_loop() -> None:
    """Poll active workflows with schedule_trigger nodes every 5 seconds and enqueue due runs."""
    while True:
        try:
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
        except Exception:
            pass
        await asyncio.sleep(5)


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


# --- S1: Local-only Host & Origin protection middleware for /api/* ---
@app.middleware("http")
async def local_host_and_origin_guard(request: Request, call_next):
    if request.url.path.startswith("/api/"):
        host_header = request.headers.get("host", "")
        hostname = _extract_hostname(host_header)
        if hostname not in ALLOWED_LOCAL_HOSTS:
            return JSONResponse({"detail": f"Forbidden Host header: {host_header}"}, status_code=403)
        if request.method.upper() in STATE_CHANGING_METHODS:
            origin = (request.headers.get("origin") or "").strip()
            if origin:
                parsed = urlparse(origin)
                o_host = (parsed.hostname or "").lower()
                if o_host not in {"localhost", "127.0.0.1", "::1"}:
                    return JSONResponse({"detail": f"Forbidden cross-site Origin: {origin}"}, status_code=403)
                # If both Host and Origin specify ports, they must match
                host_port = host_header.rsplit(":", 1)[1] if ":" in host_header and not host_header.endswith("]") else None
                if parsed.port and host_port and str(parsed.port) != host_port:
                    return JSONResponse({"detail": f"Origin port mismatch: {origin}"}, status_code=403)
    return await call_next(request)


if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class WorkflowPayload(BaseModel):
    id: str | None = None
    name: str = "Untitled Workflow"
    description: str = ""
    active: bool = False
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


@app.post("/api/plugins/reload")
def reload_plugins_endpoint():
    cat = ff_nodes.reload_plugins()
    return {"count": len(cat), "nodes": cat}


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


@app.post("/api/workflows")
def create_workflow(payload: WorkflowPayload):
    return store.save_workflow(payload.model_dump())


@app.put("/api/workflows/{wf_id}")
def update_workflow(wf_id: str, payload: WorkflowPayload):
    data = payload.model_dump()
    data["id"] = wf_id
    return store.save_workflow(data)


@app.delete("/api/workflows/{wf_id}")
def delete_workflow(wf_id: str):
    if not store.delete_workflow(wf_id):
        raise HTTPException(status_code=404, detail="Workflow not found")
    return {"deleted": wf_id}


@app.post("/api/workflows/{wf_id}/run")
async def run_workflow_endpoint(wf_id: str, request: Request):
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    trigger_payload = None
    try:
        body = await request.json()
        if isinstance(body, dict) and "payload" in body:
            trigger_payload = body["payload"]
    except Exception:
        pass
    run_timeout = (wf.get("settings") or {}).get("run_timeout_s")
    rec = await run_workflow(
        wf,
        store.get_secrets_map(),
        trigger_type="manual",
        trigger_payload=trigger_payload,
        store=store,
        run_timeout_s=float(run_timeout) if run_timeout else None,
    )
    saved = store.save_execution(rec)
    return saved


@app.post("/api/workflows/{wf_id}/run-stream")
async def run_workflow_stream_endpoint(wf_id: str, request: Request):
    """Execute a workflow and stream live run_start / node_start / node_done / run_done SSE events."""
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    trigger_payload = None
    try:
        body = await request.json()
        if isinstance(body, dict) and "payload" in body:
            trigger_payload = body["payload"]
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
                trigger_type="manual",
                trigger_payload=trigger_payload,
                store=store,
                on_event=on_event,
                execution_id=ex_id,
                run_timeout_s=float(run_timeout) if run_timeout else None,
            )
            saved = store.save_execution(rec)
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
    return store.save_workflow(converted)


@app.get("/api/executions")
def list_executions(workflow_id: str | None = None, limit: int = 40):
    return {"executions": store.list_executions(workflow_id=workflow_id, limit=limit)}


@app.delete("/api/executions/prune")
def prune_executions_endpoint(keep: int = 100):
    removed = store.prune_executions(keep=keep)
    return {"pruned": removed, "kept": max(0, keep)}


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

    raw_bytes = await request.body()
    secrets = store.get_secrets_map()

    # Optional webhook HMAC-SHA256 / secret auth
    raw_secret = wh_cfg.get("webhook_secret") or ""
    if raw_secret:
        resolved_secret = str(resolve_value(raw_secret, {}, {}, secrets)).strip()
        if resolved_secret and not verify_webhook_auth(resolved_secret, request.headers, raw_bytes):
            raise HTTPException(status_code=401, detail="Invalid or missing webhook secret / HMAC-SHA256 signature")

    try:
        body = json.loads(raw_bytes.decode("utf-8")) if raw_bytes else {}
    except Exception:
        body = raw_bytes.decode("utf-8", errors="replace") if raw_bytes else {}
    payload: dict[str, Any] = body if isinstance(body, dict) else {"body": body}
    if request.query_params:
        payload = {**dict(request.query_params), **payload}

    has_responder = any(n.get("type") == "respond_webhook" for n in wf.get("nodes", []))
    ex_id, resp_fut = job_queue.enqueue(
        wf,
        trigger_type="webhook",
        payload=payload,
        expect_webhook_response=has_responder,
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


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("FLOWFORGE_PORT", "8600"))
    uvicorn.run("server:app", host="127.0.0.1", port=port, reload=False)
