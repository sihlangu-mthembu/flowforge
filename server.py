"""FlowForge — FastAPI server, webhook receiver, background scheduler, and static UI."""

from __future__ import annotations

import asyncio
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from croniter import croniter
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from flowforge.engine import run_workflow
from flowforge.importer import import_n8n_workflow
from flowforge.nodes import NODE_CATALOG
from flowforge.seed import seed_if_empty
from flowforge.storage import DEFAULT_DB, Store

STATIC_DIR = Path(__file__).resolve().parent / "static"
store = Store(Path(os.getenv("FLOWFORGE_DB", str(DEFAULT_DB))))
seed_if_empty(store)

_last_scheduled: dict[str, float] = {}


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


async def _scheduler_loop() -> None:
    """Poll active workflows with schedule_trigger nodes every 5 seconds."""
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
                    rec = await run_workflow(wf, store.get_secrets_map(), trigger_type="schedule")
                    store.save_execution(rec)
        except Exception:
            pass
        await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task = asyncio.create_task(_scheduler_loop())
    try:
        yield
    finally:
        task.cancel()


app = FastAPI(title="FlowForge", version="0.1.0", lifespan=lifespan)
if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class WorkflowPayload(BaseModel):
    id: str | None = None
    name: str = "Untitled Workflow"
    description: str = ""
    active: bool = False
    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []


class SecretPayload(BaseModel):
    key: str
    value: str


@app.get("/")
def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/nodes")
def list_nodes():
    return {"nodes": NODE_CATALOG}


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
    rec = await run_workflow(wf, store.get_secrets_map(), trigger_type="manual", trigger_payload=trigger_payload)
    saved = store.save_execution(rec)
    return saved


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


@app.api_route("/webhook/{wf_id}", methods=["GET", "POST", "PUT"])
async def webhook_receiver(wf_id: str, request: Request):
    wf = store.get_workflow(wf_id)
    if not wf:
        raise HTTPException(status_code=404, detail="Workflow not found")
    try:
        body = await request.json()
    except Exception:
        raw_bytes = await request.body()
        body = raw_bytes.decode("utf-8", errors="replace") if raw_bytes else {}
    payload: dict[str, Any] = body if isinstance(body, dict) else {"body": body}
    if request.query_params:
        payload = {**dict(request.query_params), **payload}
    rec = await run_workflow(wf, store.get_secrets_map(), trigger_type="webhook", trigger_payload=payload)
    saved = store.save_execution(rec)
    return JSONResponse(saved, status_code=200 if saved["status"] == "success" else 500)


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("FLOWFORGE_PORT", "8600"))
    uvicorn.run("server:app", host="127.0.0.1", port=port, reload=False)
