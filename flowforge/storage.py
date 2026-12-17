"""SQLite persistence for FlowForge workflows, executions, and local secrets."""

from __future__ import annotations

import base64
import json
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from cryptography.fernet import Fernet, InvalidToken

DEFAULT_DB = Path(__file__).resolve().parent.parent / "data" / "flowforge.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS workflows (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    active      INTEGER NOT NULL DEFAULT 0,
    nodes_json  TEXT NOT NULL,
    edges_json  TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS executions (
    id                TEXT PRIMARY KEY,
    workflow_id       TEXT NOT NULL,
    workflow_name     TEXT NOT NULL,
    trigger_type      TEXT NOT NULL,
    status            TEXT NOT NULL,
    error             TEXT,
    started_at        TEXT NOT NULL,
    finished_at       TEXT NOT NULL,
    duration_ms       REAL NOT NULL,
    node_results_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_exec_wf ON executions (workflow_id, started_at DESC);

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
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Store:
    def __init__(self, db_path: Path = DEFAULT_DB) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.key_path = self.db_path.parent / ".vault.key"
        self._fernet = self._load_or_create_fernet()
        with self._conn() as conn:
            conn.executescript(SCHEMA)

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
        wf = {
            "id": wf_id,
            "name": str(data.get("name") or "Untitled Workflow"),
            "description": str(data.get("description") or ""),
            "active": bool(data.get("active", False)),
            "nodes": data.get("nodes") or [],
            "edges": data.get("edges") or [],
            "created_at": created,
            "updated_at": now,
        }
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO workflows
                    (id, name, description, active, nodes_json, edges_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    wf["id"],
                    wf["name"],
                    wf["description"],
                    int(wf["active"]),
                    json.dumps(wf["nodes"]),
                    json.dumps(wf["edges"]),
                    wf["created_at"],
                    wf["updated_at"],
                ),
            )
            conn.commit()
        return wf

    def delete_workflow(self, wf_id: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM workflows WHERE id = ?", (wf_id,))
            conn.commit()
            return cur.rowcount > 0

    @staticmethod
    def _row_to_workflow(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": row["id"],
            "name": row["name"],
            "description": row["description"],
            "active": bool(row["active"]),
            "nodes": json.loads(row["nodes_json"]),
            "edges": json.loads(row["edges_json"]),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    # --- Executions ---
    def save_execution(self, rec: dict[str, Any]) -> dict[str, Any]:
        ex_id = str(rec.get("id") or f"ex_{uuid.uuid4().hex[:10]}")
        out = {**rec, "id": ex_id}
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO executions
                    (id, workflow_id, workflow_name, trigger_type, status, error,
                     started_at, finished_at, duration_ms, node_results_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                ),
            )
            conn.commit()
        return out

    def list_executions(self, workflow_id: str | None = None, limit: int = 40) -> list[dict[str, Any]]:
        with self._conn() as conn:
            if workflow_id:
                rows = conn.execute(
                    "SELECT * FROM executions WHERE workflow_id = ? ORDER BY started_at DESC LIMIT ?",
                    (workflow_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM executions ORDER BY started_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [self._row_to_execution(r) for r in rows]

    def get_execution(self, ex_id: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM executions WHERE id = ?", (ex_id,)).fetchone()
            return self._row_to_execution(row) if row else None

    def prune_executions(self, keep: int = 100) -> int:
        keep = max(0, int(keep))
        with self._conn() as conn:
            cur = conn.execute(
                """
                DELETE FROM executions
                WHERE id NOT IN (
                    SELECT id FROM executions ORDER BY started_at DESC LIMIT ?
                )
                """,
                (keep,),
            )
            return cur.rowcount

    @staticmethod
    def _row_to_execution(row: sqlite3.Row) -> dict[str, Any]:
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
