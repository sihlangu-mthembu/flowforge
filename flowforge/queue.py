"""Durable SQLite-backed background job queue with per-workflow concurrency limits and cancellation (E3)."""

from __future__ import annotations

import asyncio
import json
from collections import defaultdict
from typing import Any, Callable

from flowforge.engine import maybe_trigger_error_workflow, run_workflow
from flowforge.expressions import resolve_value
from flowforge.storage import Store


class JobQueue:
    """Dispatches queued workflow executions from SQLite with per-workflow & concurrency-key caps (E3 + E14)."""

    def __init__(self, store_getter: Callable[[], Store], global_max_jobs: int = 16) -> None:
        self._get_store = store_getter
        self.global_max_jobs = max(1, int(global_max_jobs))
        self.active_tasks: dict[str, asyncio.Task[Any]] = {}
        self.running_per_workflow: dict[str, int] = defaultdict(int)
        self.peak_per_workflow: dict[str, int] = defaultdict(int)
        self.running_keys: set[tuple[str, str]] = set()
        self.peak_per_key: dict[str, int] = defaultdict(int)
        self.running_per_key: dict[str, int] = defaultdict(int)
        self.response_futures: dict[str, asyncio.Future[Any]] = {}
        self.done_futures: dict[str, asyncio.Future[Any]] = {}
        self._wakeup = asyncio.Event()
        self._worker_task: asyncio.Task[Any] | None = None
        self._stopped = False

    def start(self) -> None:
        self._stopped = False
        self._get_store().mark_interrupted_on_startup()
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(self._worker_loop())

    async def stop(self) -> None:
        self._stopped = True
        self._wakeup.set()
        if self._worker_task and not self._worker_task.done():
            self._worker_task.cancel()
            await asyncio.gather(self._worker_task, return_exceptions=True)
        for task in list(self.active_tasks.values()):
            task.cancel()
        if self.active_tasks:
            await asyncio.gather(*self.active_tasks.values(), return_exceptions=True)
        self.active_tasks.clear()

    def register_external_task(self, execution_id: str, task: asyncio.Task[Any]) -> None:
        """Track an SSE/manual task so POST /api/executions/{id}/cancel can stop it immediately."""
        self.active_tasks[execution_id] = task

        def _cleanup(_t: asyncio.Task[Any]) -> None:
            self.active_tasks.pop(execution_id, None)

        task.add_done_callback(_cleanup)

    def enqueue(
        self,
        wf: dict[str, Any],
        trigger_type: str = "webhook",
        payload: dict[str, Any] | None = None,
        *,
        expect_webhook_response: bool = False,
        execution_id: str | None = None,
    ) -> tuple[str, asyncio.Future[Any] | None]:
        store = self._get_store()
        enq = store.enqueue_job(wf["id"], wf.get("name", "Untitled"), trigger_type, payload, execution_id=execution_id)
        ex_id = enq["execution_id"]
        loop = asyncio.get_running_loop()
        done_fut: asyncio.Future[Any] = loop.create_future()
        self.done_futures[ex_id] = done_fut
        resp_fut: asyncio.Future[Any] | None = None
        if expect_webhook_response:
            resp_fut = loop.create_future()
            self.response_futures[ex_id] = resp_fut
        # Ensure worker is running (important for TestClient lifespan / unit runs)
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(self._worker_loop())
        self._wakeup.set()
        return ex_id, resp_fut

    async def cancel(self, execution_id: str) -> bool:
        """Cancel a running or queued execution immediately."""
        task = self.active_tasks.get(execution_id)
        if task and not task.done():
            task.cancel()
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=1.0)
            except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
                pass
            return True

        store = self._get_store()
        ex = store.get_execution(execution_id)
        if ex and ex.get("status") in ("queued", "running"):
            ex["status"] = "cancelled"
            ex["error"] = "Execution stopped by user"
            store.save_execution(ex)
            with store._conn() as conn:
                conn.execute(
                    "UPDATE jobs SET status = 'cancelled', error = 'Execution stopped by user' WHERE execution_id = ?",
                    (execution_id,),
                )
            return True
        return False

    async def _worker_loop(self) -> None:
        while not self._stopped:
            try:
                await self._dispatch_available()
                self._wakeup.clear()
                try:
                    await asyncio.wait_for(self._wakeup.wait(), timeout=0.25)
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(0.1)

    async def _dispatch_available(self) -> None:
        store = self._get_store()
        if len(self.active_tasks) >= self.global_max_jobs:
            return
        queued = store.list_queued_jobs(limit=50)
        for job in queued:
            if len(self.active_tasks) >= self.global_max_jobs:
                break
            wf_id = job["workflow_id"]
            wf = store.get_workflow(wf_id)
            if not wf:
                store.finish_job(job["id"], "failed", f"Workflow not found: {wf_id}")
                continue
            max_conc = max(1, int((wf.get("settings") or {}).get("max_concurrency") or 4))
            if self.running_per_workflow[wf_id] >= max_conc:
                continue
            # E14: Concurrency key serialization (at most 1 run per resolved key at a time)
            ck_tpl = str((wf.get("settings") or {}).get("concurrency_key") or "").strip()
            ck_val: str | None = None
            if ck_tpl:
                raw_pl = json.loads(job["payload_json"]) if job.get("payload_json") else {}
                item_pl = raw_pl if isinstance(raw_pl, dict) else {}
                ck_val = str(resolve_value(ck_tpl, item_pl, {}, {}) or "").strip() or "_default"
                if (wf_id, ck_val) in self.running_keys:
                    continue
                self.running_keys.add((wf_id, ck_val))
                self.running_per_key[ck_val] += 1
                if self.running_per_key[ck_val] > self.peak_per_key[ck_val]:
                    self.peak_per_key[ck_val] = self.running_per_key[ck_val]

            store.mark_job_running(job["id"], job["execution_id"])
            self.running_per_workflow[wf_id] += 1
            if self.running_per_workflow[wf_id] > self.peak_per_workflow[wf_id]:
                self.peak_per_workflow[wf_id] = self.running_per_workflow[wf_id]
            task = asyncio.create_task(self._execute_job(job, wf, concurrency_key=ck_val))
            self.active_tasks[job["execution_id"]] = task

    async def _execute_job(self, job: dict[str, Any], wf: dict[str, Any], *, concurrency_key: str | None = None) -> None:
        store = self._get_store()
        ex_id = job["execution_id"]
        wf_id = job["workflow_id"]
        payload = json.loads(job["payload_json"]) if job.get("payload_json") else None
        run_timeout = (wf.get("settings") or {}).get("run_timeout_s")
        run_timeout_s = float(run_timeout) if run_timeout else 120.0

        def _on_wh_resp(spec: dict[str, Any]) -> None:
            fut = self.response_futures.get(ex_id)
            if fut and not fut.done():
                fut.set_result(spec)

        try:
            rec = await run_workflow(
                wf,
                store.get_secrets_map(),
                trigger_type=job["trigger_type"],
                trigger_payload=payload,
                store=store,
                execution_id=ex_id,
                webhook_response_cb=_on_wh_resp,
                run_timeout_s=run_timeout_s,
            )
            saved = store.save_execution(rec)
            jstatus = "completed" if saved["status"] in ("success", "waiting") else saved["status"]
            store.finish_job(job["id"], jstatus, saved.get("error"))
            if saved["status"] == "error":
                await maybe_trigger_error_workflow(store, wf, saved)
            done_fut = self.done_futures.get(ex_id)
            if done_fut and not done_fut.done():
                done_fut.set_result(saved)
            resp_fut = self.response_futures.get(ex_id)
            if resp_fut and not resp_fut.done():
                resp_fut.set_result(
                    rec.get("webhook_response")
                    or {"status_code": 200 if saved["status"] == "success" else 500, "headers": {}, "body": {"execution_id": ex_id, "status": saved["status"]}}
                )
        except asyncio.CancelledError:
            ex = store.get_execution(ex_id) or {
                "id": ex_id,
                "workflow_id": wf_id,
                "workflow_name": wf.get("name", "Untitled"),
                "trigger_type": job["trigger_type"],
                "started_at": job["created_at"],
                "finished_at": job["created_at"],
                "duration_ms": 0.0,
                "node_results": {},
            }
            ex["status"] = "cancelled"
            ex["error"] = "Execution stopped by user"
            store.save_execution(ex)
            store.finish_job(job["id"], "cancelled", "Execution stopped by user")
            resp_fut = self.response_futures.get(ex_id)
            if resp_fut and not resp_fut.done():
                resp_fut.set_result({"status_code": 499, "headers": {}, "body": {"execution_id": ex_id, "status": "cancelled"}})
            raise
        except Exception as exc:
            err = f"{type(exc).__name__}: {exc}"
            store.finish_job(job["id"], "failed", err)
            resp_fut = self.response_futures.get(ex_id)
            if resp_fut and not resp_fut.done():
                resp_fut.set_result({"status_code": 500, "headers": {}, "body": {"execution_id": ex_id, "status": "error"}})
        finally:
            self.active_tasks.pop(ex_id, None)
            self.running_per_workflow[wf_id] = max(0, self.running_per_workflow[wf_id] - 1)
            if concurrency_key is not None:
                self.running_keys.discard((wf_id, concurrency_key))
                self.running_per_key[concurrency_key] = max(0, self.running_per_key[concurrency_key] - 1)
            self.response_futures.pop(ex_id, None)
            self.done_futures.pop(ex_id, None)
            self._wakeup.set()
