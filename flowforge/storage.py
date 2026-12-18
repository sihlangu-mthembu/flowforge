"""SQLite persistence for FlowForge workflows, executions, and local secrets."""

from __future__ import annotations

import base64
import getpass
import hashlib
import json
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from cryptography.fernet import Fernet, InvalidToken

from flowforge.binary import cleanup_execution_binaries

DEFAULT_DB = Path(__file__).resolve().parent.parent / "data" / "flowforge.db"
DEFAULT_MAX_NODE_BYTES = 1_000_000  # E9: 1 MB per-node stored output cap

SCHEMA = """
CREATE TABLE IF NOT EXISTS workflows (
    id            TEXT PRIMARY KEY,
    name          TEXT NOT NULL,
    description   TEXT NOT NULL DEFAULT '',
    active        INTEGER NOT NULL DEFAULT 0,
    nodes_json    TEXT NOT NULL,
    edges_json    TEXT NOT NULL,
    settings_json TEXT NOT NULL DEFAULT '{}',
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS executions (
    id                   TEXT PRIMARY KEY,
    workflow_id          TEXT NOT NULL,
    workflow_name        TEXT NOT NULL,
    trigger_type         TEXT NOT NULL,
    status               TEXT NOT NULL,
    error                TEXT,
    started_at           TEXT NOT NULL,
    finished_at          TEXT NOT NULL,
    duration_ms          REAL NOT NULL,
    node_results_json    TEXT NOT NULL,
    trigger_payload_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_exec_wf ON executions (workflow_id, started_at DESC);

CREATE TABLE IF NOT EXISTS workflow_versions (
    id            TEXT PRIMARY KEY,
    workflow_id   TEXT NOT NULL,
    version_num   INTEGER NOT NULL,
    author        TEXT NOT NULL,
    summary       TEXT NOT NULL DEFAULT '',
    snapshot_json TEXT NOT NULL,
    created_at    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wf_ver ON workflow_versions (workflow_id, version_num DESC);

CREATE TABLE IF NOT EXISTS jobs (
    id            TEXT PRIMARY KEY,
    execution_id  TEXT NOT NULL,
    workflow_id   TEXT NOT NULL,
    trigger_type  TEXT NOT NULL,
    payload_json  TEXT,
    status        TEXT NOT NULL DEFAULT 'queued',
    error         TEXT,
    created_at    TEXT NOT NULL,
    started_at    TEXT,
    finished_at   TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs (status, created_at ASC);

CREATE TABLE IF NOT EXISTS waits (
    token         TEXT PRIMARY KEY,
    execution_id  TEXT NOT NULL,
    workflow_id   TEXT NOT NULL,
    node_id       TEXT NOT NULL,
    node_type     TEXT NOT NULL,
    mode          TEXT NOT NULL,
    title         TEXT NOT NULL DEFAULT '',
    summary       TEXT NOT NULL DEFAULT '',
    form_fields   TEXT NOT NULL DEFAULT '',
    items_json    TEXT NOT NULL DEFAULT '[]',
    resume_at     TEXT,
    status        TEXT NOT NULL DEFAULT 'pending',
    created_at    TEXT NOT NULL,
    resumed_at    TEXT
);
CREATE INDEX IF NOT EXISTS idx_waits_status ON waits (status, resume_at);

CREATE TABLE IF NOT EXISTS impact_log (
    execution_id         TEXT PRIMARY KEY,
    workflow_id          TEXT NOT NULL,
    workflow_name        TEXT NOT NULL,
    status               TEXT NOT NULL,
    items_processed      INTEGER NOT NULL DEFAULT 0,
    errors_caught        INTEGER NOT NULL DEFAULT 0,
    ai_prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    ai_completion_tokens INTEGER NOT NULL DEFAULT 0,
    ai_cost_usd          REAL NOT NULL DEFAULT 0.0,
    ai_latency_ms        REAL NOT NULL DEFAULT 0.0,
    minutes_saved        REAL NOT NULL DEFAULT 0.0,
    recorded_at          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_impact_wf ON impact_log (workflow_id, recorded_at DESC);

CREATE TABLE IF NOT EXISTS audit_chain (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id TEXT UNIQUE NOT NULL,
    workflow_id  TEXT NOT NULL,
    status       TEXT NOT NULL,
    prev_hash    TEXT NOT NULL,
    chain_hash   TEXT NOT NULL,
    recorded_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS eval_cases (
    id                   TEXT PRIMARY KEY,
    workflow_id          TEXT NOT NULL,
    name                 TEXT NOT NULL,
    trigger_payload_json TEXT,
    assertions_json      TEXT NOT NULL,
    created_at           TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_eval_wf ON eval_cases (workflow_id);

CREATE TABLE IF NOT EXISTS eval_runs (
    id          TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL,
    version_num INTEGER NOT NULL DEFAULT 0,
    score       REAL NOT NULL,
    passed      INTEGER NOT NULL,
    total       INTEGER NOT NULL,
    report_json TEXT NOT NULL,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS secrets (
    key        TEXT PRIMARY KEY,
    value_b64  TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS credentials (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    kind       TEXT NOT NULL,
    data_enc   TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS agent_memory (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    role       TEXT NOT NULL,
    content    TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_agent_mem_sess ON agent_memory (session_id, id ASC);

CREATE TABLE IF NOT EXISTS rag_chunks (
    id          TEXT PRIMARY KEY,
    collection  TEXT NOT NULL,
    doc_name    TEXT NOT NULL DEFAULT '',
    page        INTEGER NOT NULL DEFAULT 1,
    heading     TEXT NOT NULL DEFAULT '',
    text        TEXT NOT NULL,
    vector_json TEXT NOT NULL,
    meta_json   TEXT NOT NULL DEFAULT '{}',
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rag_col ON rag_chunks (collection);

CREATE TABLE IF NOT EXISTS poll_state (
    key        TEXT PRIMARY KEY,
    state_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS authoring_audit (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    actor       TEXT NOT NULL,
    action      TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    version_num INTEGER NOT NULL DEFAULT 0,
    summary     TEXT NOT NULL DEFAULT '',
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_auth_audit_wf ON authoring_audit (workflow_id, id DESC);

CREATE TABLE IF NOT EXISTS idempotency_ledger (
    idem_key     TEXT PRIMARY KEY,
    workflow_id  TEXT NOT NULL,
    node_id      TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    action       TEXT NOT NULL DEFAULT '',
    result_json  TEXT NOT NULL DEFAULT '{}',
    created_at   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rate_limit_log (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    credential_id TEXT NOT NULL,
    ts            REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rl_cred_ts ON rate_limit_log (credential_id, ts DESC);

CREATE TABLE IF NOT EXISTS approval_votes (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    token        TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    approver     TEXT NOT NULL,
    decision     TEXT NOT NULL,
    comment      TEXT NOT NULL DEFAULT '',
    edits_json   TEXT NOT NULL DEFAULT '{}',
    channel      TEXT NOT NULL DEFAULT 'web',
    created_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_votes_token ON approval_votes (token, id ASC);

CREATE TABLE IF NOT EXISTS extraction_corrections (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id   TEXT NOT NULL,
    workflow_id    TEXT NOT NULL,
    field_name     TEXT NOT NULL,
    original_json  TEXT NOT NULL,
    corrected_json TEXT NOT NULL,
    approver       TEXT NOT NULL,
    created_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_corr_wf ON extraction_corrections (workflow_id, id DESC);

CREATE TABLE IF NOT EXISTS recon_breaks (
    scope         TEXT NOT NULL,
    break_key     TEXT NOT NULL,
    break_type    TEXT NOT NULL,
    details_json  TEXT NOT NULL DEFAULT '{}',
    first_seen_at TEXT NOT NULL,
    last_seen_at  TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'open',
    PRIMARY KEY (scope, break_key)
);

CREATE TABLE IF NOT EXISTS env_vars (
    env        TEXT NOT NULL,
    key        TEXT NOT NULL,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (env, key)
);

CREATE TABLE IF NOT EXISTS templates (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    parameters_json TEXT NOT NULL DEFAULT '[]',
    workflow_json   TEXT NOT NULL,
    created_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS prompt_registry (
    id               TEXT PRIMARY KEY,
    name             TEXT NOT NULL,
    version          INTEGER NOT NULL,
    system_prompt    TEXT NOT NULL DEFAULT '',
    user_prompt      TEXT NOT NULL DEFAULT '',
    eval_workflow_id TEXT NOT NULL DEFAULT '',
    eval_score       REAL,
    status           TEXT NOT NULL DEFAULT 'draft',
    unevaluated      INTEGER NOT NULL DEFAULT 0,
    forced_by        TEXT NOT NULL DEFAULT '',
    created_at       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_prompt_name_ver ON prompt_registry (name, version DESC);

CREATE TABLE IF NOT EXISTS approved_agent_plans (
    id             TEXT PRIMARY KEY,
    execution_id   TEXT NOT NULL,
    token          TEXT NOT NULL UNIQUE,
    tool           TEXT NOT NULL,
    args_hash      TEXT NOT NULL,
    arguments_json TEXT NOT NULL,
    rationale      TEXT NOT NULL DEFAULT '',
    approver       TEXT NOT NULL,
    expires_at     TEXT NOT NULL,
    hmac_sig       TEXT NOT NULL,
    consumed       INTEGER NOT NULL DEFAULT 0,
    consumed_at    TEXT,
    created_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_agent_plans_exec ON approved_agent_plans (execution_id, created_at DESC);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def redact_secrets(obj: Any, secret_values: list[str]) -> Any:
    """Recursively replace any stored secret value (len >= 4) with '***' before persistence."""
    vals = [s for s in secret_values if isinstance(s, str) and len(s) >= 4]
    if not vals:
        return obj
    if isinstance(obj, str):
        out = obj
        for s in vals:
            if s in out:
                out = out.replace(s, "***")
        return out
    if isinstance(obj, list):
        return [redact_secrets(v, vals) for v in obj]
    if isinstance(obj, dict):
        return {k: redact_secrets(v, vals) for k, v in obj.items()}
    return obj


def canonical_workflow_dict(wf: dict[str, Any]) -> dict[str, Any]:
    """Stable, git-diffable workflow representation (strips ephemeral timestamps)."""
    return {
        "active": bool(wf.get("active", False)),
        "description": str(wf.get("description") or ""),
        "edges": wf.get("edges") or [],
        "id": str(wf.get("id") or ""),
        "name": str(wf.get("name") or "Untitled Workflow"),
        "nodes": wf.get("nodes") or [],
        "settings": wf.get("settings") if isinstance(wf.get("settings"), dict) else {},
    }


def canonical_workflow_json(wf: dict[str, Any]) -> str:
    """Byte-identical canonical JSON representation for git diffs (E8)."""
    return json.dumps(canonical_workflow_dict(wf), indent=2, sort_keys=True) + "\n"


def _diff_summary(prev: dict[str, Any] | None, cur: dict[str, Any]) -> str:
    if prev is None:
        return f"Initial version ({len(cur.get('nodes', []))} nodes, {len(cur.get('edges', []))} edges)"
    p_nodes = {n["id"]: n for n in (prev.get("nodes") or [])}
    c_nodes = {n["id"]: n for n in (cur.get("nodes") or [])}
    added = len(set(c_nodes) - set(p_nodes))
    removed = len(set(p_nodes) - set(c_nodes))
    edited = sum(1 for k in (set(c_nodes) & set(p_nodes)) if c_nodes[k] != p_nodes[k])
    e_delta = len(cur.get("edges") or []) - len(prev.get("edges") or [])
    parts = []
    if added:
        parts.append(f"+{added} node{'s' if added != 1 else ''}")
    if removed:
        parts.append(f"-{removed} node{'s' if removed != 1 else ''}")
    if edited:
        parts.append(f"~{edited} edited")
    if e_delta:
        parts.append(f"{e_delta:+d} edge{'s' if abs(e_delta) != 1 else ''}")
    if prev.get("name") != cur.get("name"):
        parts.append("renamed")
    if (prev.get("settings") or {}) != (cur.get("settings") or {}):
        parts.append("settings updated")
    return ", ".join(parts) or "metadata updated"


def _truncate_node_results(node_results: dict[str, Any], max_bytes: int = DEFAULT_MAX_NODE_BYTES) -> dict[str, Any]:
    """E9: Cap stored output data per node (default 1 MB) with a clear truncation note."""
    out: dict[str, Any] = {}
    for nid, rec in (node_results or {}).items():
        if not isinstance(rec, dict):
            out[nid] = rec
            continue
        raw = json.dumps(rec, default=str).encode("utf-8")
        if len(raw) <= max_bytes:
            out[nid] = rec
            continue
        slim = {
            **rec,
            "outputs": {
                port: [
                    {
                        "_truncated": True,
                        "note": f"Output exceeded {max_bytes} byte cap ({len(raw)} bytes); truncated for storage.",
                        "preview": json.dumps(plist[:1], default=str)[:500],
                    }
                ]
                for port, plist in (rec.get("outputs") or {}).items()
            },
            "truncated": True,
            "truncation_note": f"Node output exceeded {max_bytes} byte limit ({len(raw)} bytes) and was truncated.",
        }
        out[nid] = slim
    return out


class Store:
    def __init__(self, db_path: Path = DEFAULT_DB, max_node_bytes: int = DEFAULT_MAX_NODE_BYTES) -> None:
        self.db_path = Path(db_path)
        self.max_node_bytes = max(512, int(max_node_bytes))
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.key_path = self.db_path.parent / ".vault.key"
        self._fernet = self._load_or_create_fernet()
        with self._conn() as conn:
            conn.executescript(SCHEMA)
            cols = {r["name"] for r in conn.execute("PRAGMA table_info(workflows)").fetchall()}
            if "settings_json" not in cols:
                conn.execute("ALTER TABLE workflows ADD COLUMN settings_json TEXT NOT NULL DEFAULT '{}'")
            ecols = {r["name"] for r in conn.execute("PRAGMA table_info(executions)").fetchall()}
            if "trigger_payload_json" not in ecols:
                conn.execute("ALTER TABLE executions ADD COLUMN trigger_payload_json TEXT")
            wcols = {r["name"] for r in conn.execute("PRAGMA table_info(waits)").fetchall()}
            for col_name, col_def in (
                ("required_approvers", "INTEGER NOT NULL DEFAULT 1"),
                ("started_by", "TEXT NOT NULL DEFAULT ''"),
                ("editable_fields", "TEXT NOT NULL DEFAULT ''"),
                ("sla_due_at", "TEXT"),
                ("escalate_at", "TEXT"),
                ("escalate_action", "TEXT NOT NULL DEFAULT 'none'"),
                ("escalated", "INTEGER NOT NULL DEFAULT 0"),
            ):
                if col_name not in wcols:
                    conn.execute(f"ALTER TABLE waits ADD COLUMN {col_name} {col_def}")
            pcols = {r["name"] for r in conn.execute("PRAGMA table_info(prompt_registry)").fetchall()}
            for col_name, col_def in (
                ("unevaluated", "INTEGER NOT NULL DEFAULT 0"),
                ("forced_by", "TEXT NOT NULL DEFAULT ''"),
            ):
                if col_name not in pcols:
                    conn.execute(f"ALTER TABLE prompt_registry ADD COLUMN {col_name} {col_def}")
            vcols = {r["name"] for r in conn.execute("PRAGMA table_info(approval_votes)").fetchall()}
            for col_name, col_def in (
                ("approver_id", "TEXT NOT NULL DEFAULT ''"),
                ("identity_source", "TEXT NOT NULL DEFAULT 'local_os'"),
                ("identity_label", "TEXT NOT NULL DEFAULT 'local, not four-eyes'"),
                ("item_version", "TEXT NOT NULL DEFAULT ''"),
            ):
                if col_name not in vcols:
                    conn.execute(f"ALTER TABLE approval_votes ADD COLUMN {col_name} {col_def}")

    def signing_key(self) -> bytes:
        """Return server-held HMAC key bytes derived from the local vault key."""
        if not self.key_path.exists():
            self._load_or_create_fernet()
        return self.key_path.read_bytes().strip()

    def _load_or_create_fernet(self) -> Fernet:
        if self.key_path.exists():
            key = self.key_path.read_bytes().strip()
        else:
            key = Fernet.generate_key()
            self.key_path.write_bytes(key)
        return Fernet(key)

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    # --- Workflows ---
    def list_workflows(self) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM workflows ORDER BY updated_at DESC").fetchall()
            return [self._row_to_workflow(r) for r in rows]

    def get_workflow(self, wf_id: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM workflows WHERE id = ?", (wf_id,)).fetchone()
            return self._row_to_workflow(row) if row else None

    def save_workflow(self, data: dict[str, Any]) -> dict[str, Any]:
        now = _now()
        wf_id = str(data.get("id") or f"wf_{uuid.uuid4().hex[:8]}")
        existing = self.get_workflow(wf_id)
        created = existing["created_at"] if existing else now
        settings = dict(data.get("settings")) if isinstance(data.get("settings"), dict) else dict(existing.get("settings", {}) if existing else {})
        if data.get("mcp_exposed") is not None:
            settings["mcp_exposed"] = bool(data["mcp_exposed"])
        if data.get("draft") is not None:
            settings["draft"] = bool(data["draft"])
        wf = {
            "id": wf_id,
            "name": str(data.get("name") or "Untitled Workflow"),
            "description": str(data.get("description") or ""),
            "active": bool(data.get("active", False)),
            "mcp_exposed": bool(settings.get("mcp_exposed", False)),
            "draft": bool(settings.get("draft", False)),
            "nodes": data.get("nodes") or [],
            "edges": data.get("edges") or [],
            "settings": settings,
            "created_at": created,
            "updated_at": now,
        }
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO workflows
                    (id, name, description, active, nodes_json, edges_json, settings_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    wf["id"],
                    wf["name"],
                    wf["description"],
                    int(wf["active"]),
                    json.dumps(wf["nodes"]),
                    json.dumps(wf["edges"]),
                    json.dumps(wf["settings"]),
                    wf["created_at"],
                    wf["updated_at"],
                ),
            )
            # E8: Record workflow version if snapshot changed or first version
            snap = canonical_workflow_json(wf)
            last_v = conn.execute(
                "SELECT version_num, snapshot_json FROM workflow_versions WHERE workflow_id = ? ORDER BY version_num DESC LIMIT 1",
                (wf["id"],),
            ).fetchone()
            if last_v is None or last_v["snapshot_json"] != snap:
                prev_dict = json.loads(last_v["snapshot_json"]) if last_v else None
                next_ver = (int(last_v["version_num"]) + 1) if last_v else 1
                summary = str(data.get("_version_summary") or _diff_summary(prev_dict, canonical_workflow_dict(wf)))
                try:
                    author = getpass.getuser()
                except Exception:
                    author = "local"
                conn.execute(
                    """
                    INSERT INTO workflow_versions (id, workflow_id, version_num, author, summary, snapshot_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (f"ver_{uuid.uuid4().hex[:10]}", wf["id"], next_ver, author, summary, snap, now),
                )
            conn.commit()
        return wf

    def list_workflow_versions(self, wf_id: str, limit: int = 50) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT id, workflow_id, version_num, author, summary, created_at FROM workflow_versions WHERE workflow_id = ? ORDER BY version_num DESC LIMIT ?",
                (wf_id, limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_workflow_version(self, wf_id: str, version_num: int) -> dict[str, Any] | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM workflow_versions WHERE workflow_id = ? AND version_num = ?",
                (wf_id, int(version_num)),
            ).fetchone()
            if not row:
                return None
            return {
                "id": row["id"],
                "workflow_id": row["workflow_id"],
                "version_num": row["version_num"],
                "author": row["author"],
                "summary": row["summary"],
                "snapshot": json.loads(row["snapshot_json"]),
                "created_at": row["created_at"],
            }

    def rollback_workflow(self, wf_id: str, version_num: int) -> dict[str, Any] | None:
        ver = self.get_workflow_version(wf_id, version_num)
        if not ver:
            return None
        restored = {**ver["snapshot"], "id": wf_id, "_version_summary": f"Rollback to v{version_num}"}
        return self.save_workflow(restored)

    def delete_workflow(self, wf_id: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM workflows WHERE id = ?", (wf_id,))
            conn.commit()
            return cur.rowcount > 0

    @staticmethod
    def _row_to_workflow(row: sqlite3.Row) -> dict[str, Any]:
        keys = row.keys()
        settings = json.loads(row["settings_json"]) if "settings_json" in keys and row["settings_json"] else {}
        return {
            "id": row["id"],
            "name": row["name"],
            "description": row["description"],
            "active": bool(row["active"]),
            "mcp_exposed": bool(settings.get("mcp_exposed", False)),
            "draft": bool(settings.get("draft", False)),
            "nodes": json.loads(row["nodes_json"]),
            "edges": json.loads(row["edges_json"]),
            "settings": settings,
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    # --- Executions ---
    def save_execution(self, rec: dict[str, Any]) -> dict[str, Any]:
        ex_id = str(rec.get("id") or f"ex_{uuid.uuid4().hex[:10]}")
        secret_vals = list(self.get_secrets_map().values())
        clean_results = _truncate_node_results(
            redact_secrets(rec.get("node_results") or {}, secret_vals),
            max_bytes=self.max_node_bytes,
        )
        clean_err = redact_secrets(rec.get("error"), secret_vals)
        trig_payload = redact_secrets(rec.get("trigger_payload"), secret_vals) if "trigger_payload" in rec else None
        if trig_payload is None:
            existing_ex = self.get_execution(ex_id)
            if existing_ex and existing_ex.get("trigger_payload") is not None:
                trig_payload = existing_ex["trigger_payload"]
        out = {**rec, "id": ex_id, "node_results": clean_results, "error": clean_err, "trigger_payload": trig_payload}
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO executions
                    (id, workflow_id, workflow_name, trigger_type, status, error,
                     started_at, finished_at, duration_ms, node_results_json, trigger_payload_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    out["id"],
                    out["workflow_id"],
                    out["workflow_name"],
                    out["trigger_type"],
                    out["status"],
                    out.get("error"),
                    out["started_at"],
                    out["finished_at"],
                    out["duration_ms"],
                    json.dumps(out["node_results"]),
                    json.dumps(trig_payload) if trig_payload is not None else None,
                ),
            )
            conn.commit()
        if out.get("status") in ("success", "error"):
            self._record_impact(out)
        if out.get("status") in ("success", "error", "cancelled"):
            self._append_audit_chain(out)
        return out

    @staticmethod
    def _compute_chain_hash(prev_hash: str, ex_id: str, wf_id: str, status: str, node_results_json: str) -> str:
        raw = f"{prev_hash}|{ex_id}|{wf_id}|{status}|{node_results_json}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def _append_audit_chain(self, ex: dict[str, Any]) -> None:
        nr_json = json.dumps(ex.get("node_results") or {}, sort_keys=True)
        with self._conn() as conn:
            exists = conn.execute("SELECT 1 FROM audit_chain WHERE execution_id = ?", (ex["id"],)).fetchone()
            if exists:
                return
            last = conn.execute("SELECT chain_hash FROM audit_chain ORDER BY seq DESC LIMIT 1").fetchone()
            prev_hash = last["chain_hash"] if last else "GENESIS"
            chash = self._compute_chain_hash(prev_hash, ex["id"], ex["workflow_id"], ex["status"], nr_json)
            conn.execute(
                """
                INSERT INTO audit_chain (execution_id, workflow_id, status, prev_hash, chain_hash, recorded_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (ex["id"], ex["workflow_id"], ex["status"], prev_hash, chash, _now()),
            )

    def verify_audit_chain(self) -> dict[str, Any]:
        """P6.2: Cryptographically verify every execution hash & chain link from GENESIS."""
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM audit_chain ORDER BY seq ASC").fetchall()
            expected_prev = "GENESIS"
            checked = 0
            for r in rows:
                checked += 1
                if r["prev_hash"] != expected_prev:
                    return {
                        "valid": False,
                        "checked": checked,
                        "broken_seq": r["seq"],
                        "execution_id": r["execution_id"],
                        "reason": "prev_hash chain link mismatch",
                    }
                ex_row = conn.execute(
                    "SELECT workflow_id, status, node_results_json FROM executions WHERE id = ?",
                    (r["execution_id"],),
                ).fetchone()
                if not ex_row:
                    return {
                        "valid": False,
                        "checked": checked,
                        "broken_seq": r["seq"],
                        "execution_id": r["execution_id"],
                        "reason": "execution record deleted or missing",
                    }
                nr_canon = json.dumps(json.loads(ex_row["node_results_json"]), sort_keys=True)
                recomputed = self._compute_chain_hash(
                    r["prev_hash"], r["execution_id"], ex_row["workflow_id"], ex_row["status"], nr_canon
                )
                if recomputed != r["chain_hash"]:
                    return {
                        "valid": False,
                        "checked": checked,
                        "broken_seq": r["seq"],
                        "execution_id": r["execution_id"],
                        "reason": "execution payload hash tampered",
                    }
                expected_prev = r["chain_hash"]
            return {"valid": True, "checked": checked, "head_hash": expected_prev}

    # --- A7 / Phase 6.5: Workflow Eval & Regression Cases ---
    def save_eval_case(
        self,
        workflow_id: str,
        name: str,
        trigger_payload: dict[str, Any] | None,
        assertions: list[dict[str, Any]],
        case_id: str | None = None,
    ) -> dict[str, Any]:
        cid = str(case_id or f"ev_{uuid.uuid4().hex[:8]}")
        now = _now()
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO eval_cases
                    (id, workflow_id, name, trigger_payload_json, assertions_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (cid, workflow_id, name.strip() or cid, json.dumps(trigger_payload) if trigger_payload is not None else None, json.dumps(assertions), now),
            )
        return {"id": cid, "workflow_id": workflow_id, "name": name.strip() or cid, "trigger_payload": trigger_payload, "assertions": assertions, "created_at": now}

    def list_eval_cases(self, workflow_id: str) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM eval_cases WHERE workflow_id = ? ORDER BY created_at ASC", (workflow_id,)).fetchall()
            return [
                {
                    "id": r["id"],
                    "workflow_id": r["workflow_id"],
                    "name": r["name"],
                    "trigger_payload": json.loads(r["trigger_payload_json"]) if r["trigger_payload_json"] else None,
                    "assertions": json.loads(r["assertions_json"]),
                    "created_at": r["created_at"],
                }
                for r in rows
            ]

    def save_eval_run(self, workflow_id: str, version_num: int, score: float, passed: int, total: int, report: dict[str, Any]) -> dict[str, Any]:
        rid = f"evr_{uuid.uuid4().hex[:8]}"
        now = _now()
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO eval_runs (id, workflow_id, version_num, score, passed, total, report_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (rid, workflow_id, int(version_num), float(score), int(passed), int(total), json.dumps(report), now),
            )
        return {"id": rid, "workflow_id": workflow_id, "version_num": version_num, "score": score, "passed": passed, "total": total, "created_at": now}

    def list_eval_runs(self, workflow_id: str, limit: int = 20) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM eval_runs WHERE workflow_id = ? ORDER BY created_at DESC LIMIT ?", (workflow_id, limit)).fetchall()
            return [
                {
                    "id": r["id"],
                    "workflow_id": r["workflow_id"],
                    "version_num": r["version_num"],
                    "score": r["score"],
                    "passed": r["passed"],
                    "total": r["total"],
                    "report": json.loads(r["report_json"]),
                    "created_at": r["created_at"],
                }
                for r in rows
            ]

    def _record_impact(self, ex: dict[str, Any]) -> None:
        wf = self.get_workflow(ex["workflow_id"])
        mins_saved = float(((wf or {}).get("settings") or {}).get("minutes_saved_per_run") or 0.0)
        if ex.get("status") != "success":
            mins_saved = 0.0
        items_proc = 0
        errors_caught = 0
        prompt_toks = 0
        comp_toks = 0
        cost_usd = 0.0
        ai_lat = 0.0
        for r in (ex.get("node_results") or {}).values():
            if r.get("status") == "handled_error":
                errors_caught += 1
            outs = r.get("outputs") or {}
            if outs.get("blocked") or outs.get("review"):
                errors_caught += len(outs.get("blocked") or []) + len(outs.get("review") or [])
            for plist in outs.values():
                if not isinstance(plist, list):
                    continue
                items_proc += len(plist)
                for it in plist:
                    if isinstance(it, dict) and isinstance(it.get("llm_usage"), dict):
                        u = it["llm_usage"]
                        prompt_toks += int(u.get("prompt_tokens") or 0)
                        comp_toks += int(u.get("completion_tokens") or 0)
                        cost_usd += float(u.get("cost_usd") or 0.0)
                        ai_lat += float(u.get("latency_ms") or 0.0)
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO impact_log
                    (execution_id, workflow_id, workflow_name, status, items_processed, errors_caught,
                     ai_prompt_tokens, ai_completion_tokens, ai_cost_usd, ai_latency_ms, minutes_saved, recorded_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ex["id"],
                    ex["workflow_id"],
                    ex["workflow_name"],
                    ex["status"],
                    items_proc,
                    errors_caught,
                    prompt_toks,
                    comp_toks,
                    round(cost_usd, 6),
                    round(ai_lat, 1),
                    mins_saved,
                    _now(),
                ),
            )

    def get_impact_summary(self) -> dict[str, Any]:
        with self._conn() as conn:
            rows = conn.execute(
                """
                SELECT
                    workflow_id,
                    workflow_name,
                    COUNT(*) AS runs,
                    SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END) AS ok_runs,
                    SUM(items_processed) AS items_processed,
                    SUM(errors_caught) AS errors_caught,
                    SUM(ai_prompt_tokens + ai_completion_tokens) AS ai_tokens,
                    ROUND(SUM(ai_cost_usd), 6) AS ai_cost_usd,
                    ROUND(SUM(minutes_saved) / 60.0, 2) AS hours_saved
                FROM impact_log
                GROUP BY workflow_id, workflow_name
                ORDER BY hours_saved DESC, runs DESC
                """
            ).fetchall()
            per_wf = [dict(r) for r in rows]
            totals = {
                "runs": sum(r["runs"] for r in per_wf),
                "ok_runs": sum(r["ok_runs"] for r in per_wf),
                "items_processed": sum(r["items_processed"] for r in per_wf),
                "errors_caught": sum(r["errors_caught"] for r in per_wf),
                "ai_tokens": sum(r["ai_tokens"] for r in per_wf),
                "ai_cost_usd": round(sum(r["ai_cost_usd"] for r in per_wf), 6),
                "hours_saved": round(sum(r["hours_saved"] for r in per_wf), 2),
            }
            return {"totals": totals, "by_workflow": per_wf}

    # --- Durable SQLite Job Queue (E3) ---
    def enqueue_job(
        self,
        workflow_id: str,
        workflow_name: str,
        trigger_type: str,
        payload: dict[str, Any] | None = None,
        execution_id: str | None = None,
    ) -> dict[str, Any]:
        now = _now()
        job_id = f"job_{uuid.uuid4().hex[:10]}"
        ex_id = str(execution_id or f"ex_{uuid.uuid4().hex[:10]}")
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO executions
                    (id, workflow_id, workflow_name, trigger_type, status, error,
                     started_at, finished_at, duration_ms, node_results_json)
                VALUES (?, ?, ?, ?, 'queued', NULL, ?, ?, 0.0, '{}')
                """,
                (ex_id, workflow_id, workflow_name, trigger_type, now, now),
            )
            conn.execute(
                """
                INSERT INTO jobs (id, execution_id, workflow_id, trigger_type, payload_json, status, created_at)
                VALUES (?, ?, ?, ?, ?, 'queued', ?)
                """,
                (job_id, ex_id, workflow_id, trigger_type, json.dumps(payload) if payload is not None else None, now),
            )
        return {"job_id": job_id, "execution_id": ex_id, "workflow_id": workflow_id, "status": "queued"}

    def list_queued_jobs(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE status = 'queued' ORDER BY created_at ASC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def mark_job_running(self, job_id: str, execution_id: str) -> None:
        now = _now()
        with self._conn() as conn:
            conn.execute("UPDATE jobs SET status = 'running', started_at = ? WHERE id = ?", (now, job_id))
            conn.execute("UPDATE executions SET status = 'running', started_at = ? WHERE id = ?", (now, execution_id))

    def finish_job(self, job_id: str, status: str, error: str | None = None) -> None:
        now = _now()
        with self._conn() as conn:
            conn.execute(
                "UPDATE jobs SET status = ?, error = ?, finished_at = ? WHERE id = ?",
                (status, error, now, job_id),
            )

    def mark_interrupted_on_startup(self) -> int:
        """Mark leftover queued/running jobs as interrupted, preserving 'waiting' runs across restarts."""
        now = _now()
        with self._conn() as conn:
            cur1 = conn.execute(
                "UPDATE jobs SET status = 'interrupted', error = 'Server restarted while running', finished_at = ? WHERE status IN ('queued', 'running')",
                (now,),
            )
            cur2 = conn.execute(
                "UPDATE executions SET status = 'interrupted', error = 'Server restarted while running', finished_at = ? WHERE status IN ('queued', 'running')",
                (now,),
            )
            return max(cur1.rowcount, cur2.rowcount)

    # --- Wait & Human Approval Persistence (E5) ---
    def create_wait(
        self,
        *,
        token: str,
        execution_id: str,
        workflow_id: str,
        node_id: str,
        node_type: str,
        mode: str,
        title: str = "",
        summary: str = "",
        form_fields: str = "",
        items: list[dict[str, Any]] | None = None,
        resume_at: str | None = None,
        required_approvers: int = 1,
        started_by: str = "",
        editable_fields: str = "",
        sla_due_at: str | None = None,
        escalate_at: str | None = None,
        escalate_action: str = "none",
    ) -> dict[str, Any]:
        now = _now()
        secret_vals = list(self.get_secrets_map().values())
        clean_items = redact_secrets(items or [], secret_vals)
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO waits
                    (token, execution_id, workflow_id, node_id, node_type, mode,
                     title, summary, form_fields, items_json, resume_at, status, created_at,
                     required_approvers, started_by, editable_fields, sla_due_at, escalate_at, escalate_action, escalated)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (
                    token,
                    execution_id,
                    workflow_id,
                    node_id,
                    node_type,
                    mode,
                    title,
                    summary,
                    form_fields,
                    json.dumps(clean_items),
                    resume_at,
                    now,
                    max(1, int(required_approvers or 1)),
                    str(started_by or ""),
                    str(editable_fields or ""),
                    sla_due_at,
                    escalate_at,
                    str(escalate_action or "none"),
                ),
            )
        return self.get_wait(token) or {}

    def get_wait(self, token: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM waits WHERE token = ?", (token,)).fetchone()
            return self._row_to_wait(row) if row else None

    def list_waits(self, status: str | None = "pending") -> list[dict[str, Any]]:
        with self._conn() as conn:
            if status:
                rows = conn.execute(
                    "SELECT * FROM waits WHERE status = ? ORDER BY created_at DESC",
                    (status,),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM waits ORDER BY created_at DESC LIMIT 50").fetchall()
            return [self._row_to_wait(r) for r in rows]

    def list_due_waits(self, now_iso: str | None = None) -> list[dict[str, Any]]:
        cutoff = now_iso or _now()
        with self._conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM waits
                WHERE status = 'pending' AND resume_at IS NOT NULL AND resume_at <= ?
                ORDER BY resume_at ASC
                """,
                (cutoff,),
            ).fetchall()
            return [self._row_to_wait(r) for r in rows]

    def consume_wait(self, token: str, execution_id: str) -> dict[str, Any] | None:
        """Atomically mark a pending wait as resumed so one-time links cannot be replayed."""
        now = _now()
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM waits WHERE token = ? AND execution_id = ? AND status = 'pending'",
                (token, execution_id),
            ).fetchone()
            if not row:
                return None
            cur = conn.execute(
                "UPDATE waits SET status = 'resumed', resumed_at = ? WHERE token = ? AND status = 'pending'",
                (now, token),
            )
            if cur.rowcount == 0:
                return None
            out = self._row_to_wait(row)
            out["status"] = "resumed"
            out["resumed_at"] = now
            return out

    def list_due_escalations(self, now_iso: str | None = None) -> list[dict[str, Any]]:
        cutoff = now_iso or _now()
        with self._conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM waits
                WHERE status = 'pending' AND escalated = 0 AND escalate_at IS NOT NULL AND escalate_at <= ?
                ORDER BY escalate_at ASC
                """,
                (cutoff,),
            ).fetchall()
            return [self._row_to_wait(r) for r in rows]

    def mark_wait_escalated(self, token: str) -> None:
        with self._conn() as conn:
            conn.execute("UPDATE waits SET escalated = 1 WHERE token = ?", (token,))

    def record_approval_vote(
        self,
        *,
        token: str,
        execution_id: str,
        approver: str,
        decision: str,
        comment: str = "",
        edits: dict[str, Any] | None = None,
        channel: str = "web",
        approver_id: str = "",
        identity_source: str = "local_os",
        identity_label: str = "local, not four-eyes",
        item_version: str = "",
    ) -> dict[str, Any]:
        now = _now()
        aid = (approver_id or approver).strip()
        with self._conn() as conn:
            cur = conn.execute(
                """
                INSERT INTO approval_votes (
                    token, execution_id, approver, decision, comment, edits_json, channel,
                    approver_id, identity_source, identity_label, item_version, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    token,
                    execution_id,
                    approver.strip(),
                    decision.strip().lower(),
                    comment,
                    json.dumps(edits or {}),
                    channel,
                    aid,
                    identity_source,
                    identity_label,
                    item_version,
                    now,
                ),
            )
            vid = cur.lastrowid
        return {
            "id": vid,
            "token": token,
            "execution_id": execution_id,
            "approver": approver.strip(),
            "approver_id": aid,
            "identity_source": identity_source,
            "identity_label": identity_label,
            "item_version": item_version,
            "decision": decision.strip().lower(),
            "comment": comment,
            "edits": edits or {},
            "channel": channel,
            "created_at": now,
        }

    def list_approval_votes(self, token: str) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM approval_votes WHERE token = ? ORDER BY id ASC", (token,)).fetchall()
        out = []
        for r in rows:
            keys = r.keys()
            out.append(
                {
                    "id": r["id"],
                    "token": r["token"],
                    "execution_id": r["execution_id"],
                    "approver": r["approver"],
                    "approver_id": r["approver_id"] if "approver_id" in keys and r["approver_id"] else r["approver"],
                    "identity_source": r["identity_source"] if "identity_source" in keys and r["identity_source"] else "local_os",
                    "identity_label": r["identity_label"] if "identity_label" in keys and r["identity_label"] else "local, not four-eyes",
                    "item_version": r["item_version"] if "item_version" in keys else "",
                    "decision": r["decision"],
                    "comment": r["comment"],
                    "edits": json.loads(r["edits_json"] or "{}"),
                    "channel": r["channel"],
                    "created_at": r["created_at"],
                }
            )
        return out

    def record_extraction_correction(
        self,
        *,
        execution_id: str,
        workflow_id: str,
        field_name: str,
        original_value: Any,
        corrected_value: Any,
        approver: str,
    ) -> dict[str, Any]:
        now = _now()
        with self._conn() as conn:
            cur = conn.execute(
                """
                INSERT INTO extraction_corrections (execution_id, workflow_id, field_name, original_json, corrected_json, approver, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (execution_id, workflow_id, field_name, json.dumps(original_value), json.dumps(corrected_value), approver, now),
            )
            cid = cur.lastrowid
        return {
            "id": cid,
            "execution_id": execution_id,
            "workflow_id": workflow_id,
            "field_name": field_name,
            "original": original_value,
            "corrected": corrected_value,
            "approver": approver,
            "created_at": now,
        }

    def list_extraction_corrections(self, workflow_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        lim = max(1, min(int(limit or 100), 500))
        with self._conn() as conn:
            if workflow_id:
                rows = conn.execute(
                    "SELECT * FROM extraction_corrections WHERE workflow_id = ? ORDER BY id DESC LIMIT ?",
                    (workflow_id, lim),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM extraction_corrections ORDER BY id DESC LIMIT ?", (lim,)).fetchall()
        return [
            {
                "id": r["id"],
                "execution_id": r["execution_id"],
                "workflow_id": r["workflow_id"],
                "field_name": r["field_name"],
                "original": json.loads(r["original_json"]),
                "corrected": json.loads(r["corrected_json"]),
                "approver": r["approver"],
                "created_at": r["created_at"],
            }
            for r in rows
        ]

    @staticmethod
    def _row_to_wait(row: sqlite3.Row) -> dict[str, Any]:
        keys = row.keys()
        return {
            "token": row["token"],
            "execution_id": row["execution_id"],
            "workflow_id": row["workflow_id"],
            "node_id": row["node_id"],
            "node_type": row["node_type"],
            "mode": row["mode"],
            "title": row["title"],
            "summary": row["summary"],
            "form_fields": row["form_fields"],
            "items": json.loads(row["items_json"] or "[]"),
            "resume_at": row["resume_at"],
            "status": row["status"],
            "created_at": row["created_at"],
            "resumed_at": row["resumed_at"],
            "required_approvers": int(row["required_approvers"]) if "required_approvers" in keys and row["required_approvers"] is not None else 1,
            "started_by": row["started_by"] if "started_by" in keys else "",
            "editable_fields": row["editable_fields"] if "editable_fields" in keys else "",
            "sla_due_at": row["sla_due_at"] if "sla_due_at" in keys else None,
            "escalate_at": row["escalate_at"] if "escalate_at" in keys else None,
            "escalate_action": row["escalate_action"] if "escalate_action" in keys else "none",
            "escalated": bool(row["escalated"]) if "escalated" in keys else False,
        }

    def list_executions(
        self,
        workflow_id: str | None = None,
        limit: int = 40,
        *,
        status: str | None = None,
        trigger_type: str | None = None,
        since: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if workflow_id:
            clauses.append("workflow_id = ?")
            params.append(workflow_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        if trigger_type:
            clauses.append("trigger_type = ?")
            params.append(trigger_type)
        if since:
            clauses.append("started_at >= ?")
            params.append(since)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(int(limit))
        with self._conn() as conn:
            rows = conn.execute(
                f"SELECT * FROM executions {where} ORDER BY started_at DESC LIMIT ?",
                tuple(params),
            ).fetchall()
            return [self._row_to_execution(r) for r in rows]

    def get_execution(self, ex_id: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM executions WHERE id = ?", (ex_id,)).fetchone()
            return self._row_to_execution(row) if row else None

    def prune_executions(self, keep: int | None = 100, older_than_days: int | None = None) -> int:
        stale_ids: list[str] = []
        removed = 0
        with self._conn() as conn:
            if older_than_days is not None:
                cutoff = (datetime.now(timezone.utc) - timedelta(days=max(0, int(older_than_days)))).isoformat(timespec="seconds")
                rows = conn.execute("SELECT id FROM executions WHERE started_at < ?", (cutoff,)).fetchall()
                stale_ids.extend(r["id"] for r in rows)
                cur = conn.execute("DELETE FROM executions WHERE started_at < ?", (cutoff,))
                removed += cur.rowcount
            if keep is not None:
                k = max(0, int(keep))
                rows = conn.execute(
                    "SELECT id FROM executions WHERE id NOT IN (SELECT id FROM executions ORDER BY started_at DESC LIMIT ?)",
                    (k,),
                ).fetchall()
                stale_ids.extend(r["id"] for r in rows)
                cur = conn.execute(
                    "DELETE FROM executions WHERE id NOT IN (SELECT id FROM executions ORDER BY started_at DESC LIMIT ?)",
                    (k,),
                )
                removed += cur.rowcount
        if stale_ids:
            cleanup_execution_binaries(list(set(stale_ids)))
        return removed

    @staticmethod
    def _row_to_execution(row: sqlite3.Row) -> dict[str, Any]:
        keys = row.keys()
        tp_raw = row["trigger_payload_json"] if "trigger_payload_json" in keys else None
        return {
            "id": row["id"],
            "workflow_id": row["workflow_id"],
            "workflow_name": row["workflow_name"],
            "trigger_type": row["trigger_type"],
            "status": row["status"],
            "error": row["error"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
            "duration_ms": row["duration_ms"],
            "node_results": json.loads(row["node_results_json"]),
            "trigger_payload": json.loads(tp_raw) if tp_raw else None,
        }

    # --- Secrets Vault (Fernet symmetric encryption) ---
    def set_secret(self, key: str, value: str) -> None:
        token = self._fernet.encrypt(value.encode("utf-8")).decode("ascii")
        with self._conn() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO secrets (key, value_b64, updated_at) VALUES (?, ?, ?)",
                (key.strip(), f"fernet:{token}", _now()),
            )

    def delete_secret(self, key: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM secrets WHERE key = ?", (key.strip(),))
            return cur.rowcount > 0

    def list_secret_keys(self) -> list[dict[str, str]]:
        with self._conn() as conn:
            rows = conn.execute("SELECT key, updated_at FROM secrets ORDER BY key").fetchall()
            return [{"key": r["key"], "updated_at": r["updated_at"], "encrypted": True} for r in rows]

    def get_secrets_map(self) -> dict[str, str]:
        with self._conn() as conn:
            rows = conn.execute("SELECT key, value_b64 FROM secrets").fetchall()
            out: dict[str, str] = {}
            for r in rows:
                raw = r["value_b64"]
                try:
                    if raw.startswith("fernet:"):
                        out[r["key"]] = self._fernet.decrypt(raw[7:].encode("ascii")).decode("utf-8")
                    else:
                        # Legacy base64 fallback for smooth migration
                        out[r["key"]] = base64.b64decode(raw.encode("ascii")).decode("utf-8")
                except (InvalidToken, Exception):
                    continue
            return out

    # --- Typed Credentials Vault (Bearer / Basic / API Key Header / OAuth2) ---
    def save_credential(self, name: str, kind: str, data: dict[str, Any], cred_id: str | None = None) -> dict[str, Any]:
        cid = str(cred_id or f"cred_{uuid.uuid4().hex[:8]}")
        now = _now()
        token = self._fernet.encrypt(json.dumps(data).encode("utf-8")).decode("ascii")
        with self._conn() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO credentials (id, name, kind, data_enc, updated_at) VALUES (?, ?, ?, ?, ?)",
                (cid, name.strip(), kind.strip(), f"fernet:{token}", now),
            )
        return {"id": cid, "name": name.strip(), "kind": kind.strip(), "updated_at": now}

    def list_credentials(self) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute("SELECT id, name, kind, updated_at FROM credentials ORDER BY name").fetchall()
            return [dict(r) for r in rows]

    def get_credential(self, cid_or_name: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM credentials WHERE id = ? OR name = ? LIMIT 1",
                (cid_or_name, cid_or_name),
            ).fetchone()
            if not row:
                return None
            raw = row["data_enc"]
            payload = json.loads(self._fernet.decrypt(raw[7:].encode("ascii")).decode("utf-8"))
            return {
                "id": row["id"],
                "name": row["name"],
                "kind": row["kind"],
                "data": payload,
                "updated_at": row["updated_at"],
            }

    def delete_credential(self, cid: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM credentials WHERE id = ?", (cid,))
            return cur.rowcount > 0

    # --- A3: Agent Conversation Memory (SQLite keyed by session_id) ---
    def append_agent_memory(self, session_id: str, role: str, content: str) -> None:
        with self._conn() as conn:
            conn.execute(
                "INSERT INTO agent_memory (session_id, role, content, created_at) VALUES (?, ?, ?, ?)",
                (session_id.strip(), role.strip(), str(content), _now()),
            )

    def get_agent_memory(self, session_id: str, window: int = 10) -> list[dict[str, str]]:
        lim = max(1, min(int(window or 10), 100))
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT role, content, created_at FROM agent_memory WHERE session_id = ? ORDER BY id DESC LIMIT ?",
                (session_id.strip(), lim),
            ).fetchall()
        rows = list(reversed(rows))
        return [{"role": r["role"], "content": r["content"], "created_at": r["created_at"]} for r in rows]

    def clear_agent_memory(self, session_id: str) -> int:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM agent_memory WHERE session_id = ?", (session_id.strip(),))
            return cur.rowcount

    # --- A5: Local Vector Store (SQLite rag_chunks) ---
    def upsert_rag_chunks(self, collection: str, chunks: list[dict[str, Any]]) -> int:
        now = _now()
        col = collection.strip() or "default"
        with self._conn() as conn:
            for ch in chunks:
                cid = str(ch.get("chunk_id") or ch.get("id") or f"chk_{uuid.uuid4().hex[:8]}")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO rag_chunks
                      (id, collection, doc_name, page, heading, text, vector_json, meta_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        cid,
                        col,
                        str(ch.get("doc_name") or ""),
                        int(ch.get("page") or 1),
                        str(ch.get("heading") or ""),
                        str(ch.get("text") or ""),
                        json.dumps(ch.get("vector") or []),
                        json.dumps(ch.get("meta") or {}),
                        now,
                    ),
                )
        return len(chunks)

    def list_rag_chunks(self, collection: str) -> list[dict[str, Any]]:
        col = collection.strip() or "default"
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM rag_chunks WHERE collection = ? ORDER BY id ASC",
                (col,),
            ).fetchall()
        return [
            {
                "chunk_id": r["id"],
                "collection": r["collection"],
                "doc_name": r["doc_name"],
                "page": r["page"],
                "heading": r["heading"],
                "text": r["text"],
                "vector": json.loads(r["vector_json"]),
                "meta": json.loads(r["meta_json"]),
                "created_at": r["created_at"],
            }
            for r in rows
        ]

    def delete_rag_collection(self, collection: str) -> int:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM rag_chunks WHERE collection = ?", (collection.strip() or "default",))
            return cur.rowcount

    # --- B3: Polling / Folder Watcher Persistent State ---
    def get_poll_state(self, key: str) -> dict[str, Any]:
        with self._conn() as conn:
            row = conn.execute("SELECT state_json FROM poll_state WHERE key = ?", (key,)).fetchone()
            return json.loads(row["state_json"]) if row else {}

    def set_poll_state(self, key: str, state: dict[str, Any]) -> None:
        with self._conn() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO poll_state (key, state_json, updated_at) VALUES (?, ?, ?)",
                (key, json.dumps(state), _now()),
            )

    # --- Authoring Audit Log (every API/MCP workflow change creates a version + audit entry) ---
    def record_authoring_audit(
        self,
        actor: str,
        action: str,
        workflow_id: str,
        version_num: int = 0,
        summary: str = "",
    ) -> dict[str, Any]:
        now = _now()
        with self._conn() as conn:
            cur = conn.execute(
                """
                INSERT INTO authoring_audit (actor, action, workflow_id, version_num, summary, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (actor.strip() or "local", action.strip(), workflow_id.strip(), int(version_num or 0), str(summary or ""), now),
            )
            aid = cur.lastrowid
        return {
            "id": aid,
            "actor": actor.strip() or "local",
            "action": action.strip(),
            "workflow_id": workflow_id.strip(),
            "version_num": int(version_num or 0),
            "summary": str(summary or ""),
            "created_at": now,
        }

    def list_authoring_audit(self, workflow_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        lim = max(1, min(int(limit or 50), 200))
        with self._conn() as conn:
            if workflow_id:
                rows = conn.execute(
                    "SELECT * FROM authoring_audit WHERE workflow_id = ? ORDER BY id DESC LIMIT ?",
                    (workflow_id, lim),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM authoring_audit ORDER BY id DESC LIMIT ?", (lim,)).fetchall()
        return [dict(r) for r in rows]

    # --- E13: Idempotency Ledger (exactly-once side effects) ---
    def check_idempotency(self, idem_key: str) -> dict[str, Any] | None:
        key = idem_key.strip()
        if not key:
            return None
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM idempotency_ledger WHERE idem_key = ?", (key,)).fetchone()
        if not row:
            return None
        return {
            "idem_key": row["idem_key"],
            "workflow_id": row["workflow_id"],
            "node_id": row["node_id"],
            "execution_id": row["execution_id"],
            "action": row["action"],
            "result": json.loads(row["result_json"] or "{}"),
            "created_at": row["created_at"],
        }

    def record_idempotency(
        self,
        idem_key: str,
        *,
        workflow_id: str,
        node_id: str,
        execution_id: str,
        action: str = "",
        result: dict[str, Any] | None = None,
    ) -> None:
        key = idem_key.strip()
        if not key:
            return
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO idempotency_ledger
                    (idem_key, workflow_id, node_id, execution_id, action, result_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (key, workflow_id, node_id, execution_id, action, json.dumps(result or {}, default=str), _now()),
            )

    # --- E14: Per-Credential Sliding-Window Rate Limit Log ---
    def record_rate_limit_hit(self, credential_id: str, ts: float) -> None:
        with self._conn() as conn:
            conn.execute("INSERT INTO rate_limit_log (credential_id, ts) VALUES (?, ?)", (credential_id, float(ts)))
            conn.execute("DELETE FROM rate_limit_log WHERE ts < ?", (float(ts) - 86400.0,))

    def count_rate_limit_hits(self, credential_id: str, since_ts: float) -> tuple[int, float | None]:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS cnt, MIN(ts) AS oldest FROM rate_limit_log WHERE credential_id = ? AND ts >= ?",
                (credential_id, float(since_ts)),
            ).fetchone()
        return int(row["cnt"]), (float(row["oldest"]) if row["oldest"] is not None else None)

    # --- Part 4: Reconciliation Break Ageing Across Runs ---
    def touch_recon_break(
        self,
        scope: str,
        break_key: str,
        break_type: str,
        details: dict[str, Any],
        *,
        now_dt: datetime | None = None,
    ) -> dict[str, Any]:
        now_iso = (now_dt or datetime.now(timezone.utc)).isoformat(timespec="seconds")
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM recon_breaks WHERE scope = ? AND break_key = ?",
                (scope, break_key),
            ).fetchone()
            if row and row["status"] == "open":
                first_seen = row["first_seen_at"]
                conn.execute(
                    "UPDATE recon_breaks SET break_type = ?, details_json = ?, last_seen_at = ? WHERE scope = ? AND break_key = ?",
                    (break_type, json.dumps(details, default=str), now_iso, scope, break_key),
                )
            else:
                first_seen = now_iso
                conn.execute(
                    """
                    INSERT OR REPLACE INTO recon_breaks (scope, break_key, break_type, details_json, first_seen_at, last_seen_at, status)
                    VALUES (?, ?, ?, ?, ?, ?, 'open')
                    """,
                    (scope, break_key, break_type, json.dumps(details, default=str), first_seen, now_iso),
                )
        return {"scope": scope, "break_key": break_key, "break_type": break_type, "first_seen_at": first_seen, "last_seen_at": now_iso, "status": "open"}

    def resolve_recon_break(self, scope: str, break_key: str) -> None:
        with self._conn() as conn:
            conn.execute(
                "UPDATE recon_breaks SET status = 'resolved', last_seen_at = ? WHERE scope = ? AND break_key = ? AND status = 'open'",
                (_now(), scope, break_key),
            )

    def list_recon_breaks(self, scope: str | None = None, status: str = "open") -> list[dict[str, Any]]:
        with self._conn() as conn:
            if scope:
                rows = conn.execute(
                    "SELECT * FROM recon_breaks WHERE scope = ? AND status = ? ORDER BY first_seen_at ASC",
                    (scope, status),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM recon_breaks WHERE status = ? ORDER BY first_seen_at ASC",
                    (status,),
                ).fetchall()
        return [{**dict(r), "details": json.loads(r["details_json"] or "{}")} for r in rows]

    # --- E16: Environments & Variables ($vars) ---
    def set_var(self, env: str, key: str, value: str) -> dict[str, Any]:
        e = str(env or "dev").strip().lower()
        k = str(key or "").strip()
        if not k:
            raise ValueError("Variable key cannot be empty")
        now = _now()
        with self._conn() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO env_vars (env, key, value, updated_at) VALUES (?, ?, ?, ?)",
                (e, k, str(value), now),
            )
        return {"env": e, "key": k, "value": str(value), "updated_at": now}

    def delete_var(self, env: str, key: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM env_vars WHERE env = ? AND key = ?", (str(env).strip().lower(), str(key).strip()))
            return cur.rowcount > 0

    def list_vars(self, env: str | None = None) -> list[dict[str, Any]]:
        with self._conn() as conn:
            if env:
                rows = conn.execute(
                    "SELECT env, key, value, updated_at FROM env_vars WHERE env = ? ORDER BY key ASC",
                    (str(env).strip().lower(),),
                ).fetchall()
            else:
                rows = conn.execute("SELECT env, key, value, updated_at FROM env_vars ORDER BY env ASC, key ASC").fetchall()
        return [dict(r) for r in rows]

    def get_vars_map(self, env: str = "dev") -> dict[str, str]:
        rows = self.list_vars(env)
        return {r["key"]: r["value"] for r in rows}

    # --- E17: Parameterized Workflow Templates ---
    def save_template(
        self,
        name: str,
        workflow: dict[str, Any],
        parameters: list[dict[str, Any]],
        *,
        description: str = "",
        template_id: str | None = None,
    ) -> dict[str, Any]:
        tid = template_id or f"tpl_{uuid.uuid4().hex[:8]}"
        now = _now()
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO templates (id, name, description, parameters_json, workflow_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (tid, name, description, json.dumps(parameters or []), json.dumps(workflow), now),
            )
        return {
            "id": tid,
            "name": name,
            "description": description,
            "parameters": parameters or [],
            "workflow": workflow,
            "created_at": now,
        }

    def list_templates(self) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM templates ORDER BY created_at DESC").fetchall()
        return [
            {
                "id": r["id"],
                "name": r["name"],
                "description": r["description"],
                "parameters": json.loads(r["parameters_json"] or "[]"),
                "workflow": json.loads(r["workflow_json"]),
                "created_at": r["created_at"],
            }
            for r in rows
        ]

    def get_template(self, template_id: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            r = conn.execute("SELECT * FROM templates WHERE id = ?", (template_id,)).fetchone()
        if not r:
            return None
        return {
            "id": r["id"],
            "name": r["name"],
            "description": r["description"],
            "parameters": json.loads(r["parameters_json"] or "[]"),
            "workflow": json.loads(r["workflow_json"]),
            "created_at": r["created_at"],
        }

    def delete_template(self, template_id: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM templates WHERE id = ?", (template_id,))
            return cur.rowcount > 0

    # --- Part 4 Model Governance: Prompt Registry ---
    def save_prompt_version(
        self,
        name: str,
        system_prompt: str,
        user_prompt: str,
        *,
        eval_workflow_id: str = "",
        eval_score: float | None = None,
        status: str = "draft",
        unevaluated: bool = False,
        forced_by: str = "",
    ) -> dict[str, Any]:
        pname = str(name or "").strip()
        if not pname:
            raise ValueError("Prompt name is required")
        now = _now()
        with self._conn() as conn:
            row = conn.execute("SELECT COALESCE(MAX(version), 0) AS mv FROM prompt_registry WHERE name = ?", (pname,)).fetchone()
            ver = int(row["mv"]) + 1
            pid = f"prm_{uuid.uuid4().hex[:8]}"
            if status == "active":
                conn.execute("UPDATE prompt_registry SET status = 'archived' WHERE name = ? AND status = 'active'", (pname,))
            conn.execute(
                """
                INSERT INTO prompt_registry (
                    id, name, version, system_prompt, user_prompt, eval_workflow_id, eval_score,
                    status, unevaluated, forced_by, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    pid,
                    pname,
                    ver,
                    system_prompt,
                    user_prompt,
                    eval_workflow_id,
                    eval_score,
                    status,
                    1 if unevaluated else 0,
                    str(forced_by or ""),
                    now,
                ),
            )
        return {
            "id": pid,
            "name": pname,
            "version": ver,
            "system_prompt": system_prompt,
            "user_prompt": user_prompt,
            "eval_workflow_id": eval_workflow_id,
            "eval_score": eval_score,
            "status": status,
            "unevaluated": bool(unevaluated),
            "forced_by": str(forced_by or ""),
            "created_at": now,
        }

    def get_prompt_by_id(self, prompt_id: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            r = conn.execute("SELECT * FROM prompt_registry WHERE id = ?", (prompt_id,)).fetchone()
        if not r:
            return None
        d = dict(r)
        d["unevaluated"] = bool(d.get("unevaluated"))
        return d

    def promote_prompt_version(
        self,
        prompt_id: str,
        *,
        eval_workflow_id: str = "",
        eval_score: float | None = None,
        unevaluated: bool = False,
        forced_by: str = "",
    ) -> dict[str, Any] | None:
        with self._conn() as conn:
            r = conn.execute("SELECT * FROM prompt_registry WHERE id = ?", (prompt_id,)).fetchone()
            if not r:
                return None
            pname = r["name"]
            conn.execute("UPDATE prompt_registry SET status = 'archived' WHERE name = ? AND status = 'active'", (pname,))
            conn.execute(
                """
                UPDATE prompt_registry
                SET status = 'active', eval_workflow_id = ?, eval_score = ?, unevaluated = ?, forced_by = ?
                WHERE id = ?
                """,
                (eval_workflow_id, eval_score, 1 if unevaluated else 0, str(forced_by or ""), prompt_id),
            )
            updated = conn.execute("SELECT * FROM prompt_registry WHERE id = ?", (prompt_id,)).fetchone()
        d = dict(updated)
        d["unevaluated"] = bool(d.get("unevaluated"))
        return d

    def list_prompts(self, name: str | None = None) -> list[dict[str, Any]]:
        with self._conn() as conn:
            if name:
                rows = conn.execute(
                    "SELECT * FROM prompt_registry WHERE name = ? ORDER BY version DESC",
                    (name,),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM prompt_registry ORDER BY name ASC, version DESC").fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["unevaluated"] = bool(d.get("unevaluated"))
            out.append(d)
        return out

    def get_active_prompt(self, name: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            r = conn.execute(
                "SELECT * FROM prompt_registry WHERE name = ? AND status = 'active' ORDER BY version DESC LIMIT 1",
                (name,),
            ).fetchone()
        if not r:
            return None
        d = dict(r)
        d["unevaluated"] = bool(d.get("unevaluated"))
        return d

    # --- Security Fix 1: Server-side Signed, Single-Use, Expiring Agent Plan Approvals ---
    def create_approved_agent_plan(
        self,
        *,
        execution_id: str,
        token: str,
        tool: str,
        arguments: dict[str, Any],
        rationale: str,
        approver: str,
        ttl_seconds: int = 900,
    ) -> dict[str, Any]:
        from datetime import timedelta
        from flowforge.governance import compute_plan_hash, sign_agent_plan

        now_dt = datetime.now(timezone.utc)
        created_at = now_dt.isoformat(timespec="seconds")
        expires_at = (now_dt + timedelta(seconds=max(1, int(ttl_seconds)))).isoformat(timespec="seconds")
        args_hash = compute_plan_hash(tool, arguments or {})
        sig = sign_agent_plan(
            self.signing_key(),
            execution_id=execution_id,
            token=token,
            tool=tool,
            args_hash=args_hash,
            approver=approver,
            expires_at=expires_at,
        )
        pid = f"ap_{uuid.uuid4().hex[:10]}"
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO approved_agent_plans (
                    id, execution_id, token, tool, args_hash, arguments_json, rationale,
                    approver, expires_at, hmac_sig, consumed, consumed_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, ?)
                """,
                (
                    pid,
                    execution_id,
                    token,
                    str(tool),
                    args_hash,
                    json.dumps(arguments or {}, sort_keys=True),
                    str(rationale or ""),
                    str(approver),
                    expires_at,
                    sig,
                    created_at,
                ),
            )
        return {
            "id": pid,
            "execution_id": execution_id,
            "token": token,
            "tool": str(tool),
            "args_hash": args_hash,
            "arguments": arguments or {},
            "rationale": str(rationale or ""),
            "approver": str(approver),
            "expires_at": expires_at,
            "hmac_sig": sig,
            "consumed": False,
            "created_at": created_at,
        }

    def get_approved_agent_plan(self, execution_id: str, token: str | None = None) -> dict[str, Any] | None:
        with self._conn() as conn:
            if token:
                r = conn.execute(
                    "SELECT * FROM approved_agent_plans WHERE execution_id = ? AND token = ?",
                    (execution_id, token),
                ).fetchone()
            else:
                r = conn.execute(
                    "SELECT * FROM approved_agent_plans WHERE execution_id = ? ORDER BY created_at DESC LIMIT 1",
                    (execution_id,),
                ).fetchone()
        if not r:
            return None
        d = dict(r)
        d["arguments"] = json.loads(d.get("arguments_json") or "{}")
        d["consumed"] = bool(d.get("consumed"))
        return d

    def consume_agent_plan(self, plan_id: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute(
                "UPDATE approved_agent_plans SET consumed = 1, consumed_at = ? WHERE id = ? AND consumed = 0",
                (_now(), plan_id),
            )
            return cur.rowcount > 0
