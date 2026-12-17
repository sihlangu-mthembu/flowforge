"""B3 Priority Integrations: SMTP Email Send & Parameterized Read-Only-Guarded DB Query."""

from __future__ import annotations

import asyncio
import json
import re
import smtplib
import sqlite3
from email.message import EmailMessage
from pathlib import Path
from typing import Any

from flowforge.binary import resolve_binary_ref
from flowforge.expressions import resolve_value

WORKSPACE_DIR = Path(__file__).resolve().parent.parent / "data" / "workspace"

INTEGRATION_NODE_SPECS: list[dict[str, Any]] = [
    {
        "type": "smtp_send",
        "label": "Send Email (SMTP)",
        "category": "Actions",
        "color": "#0ea5e9",
        "icon": "✉",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Send plain-text or HTML emails (with optional binary attachments) via any SMTP server.",
        "fields": [
            {"name": "credential", "label": "SMTP credential name (optional — overrides host/user/pass)", "kind": "text", "default": ""},
            {"name": "host", "label": "SMTP Host (e.g. smtp.gmail.com, localhost)", "kind": "text", "default": "localhost"},
            {"name": "port", "label": "SMTP Port (587 STARTTLS, 465 SSL, 1025 local)", "kind": "number", "default": 587},
            {"name": "use_tls", "label": "Use STARTTLS", "kind": "boolean", "default": True},
            {"name": "username", "label": "Username (optional)", "kind": "text", "default": ""},
            {"name": "password", "label": "Password (use {{ $secret.SMTP_PASS }})", "kind": "text", "default": ""},
            {"name": "from_addr", "label": "From email", "kind": "text", "default": "flowforge@localhost"},
            {"name": "to_addr", "label": "To email (supports {{ $json.email }})", "kind": "text", "default": "{{ $json.email }}"},
            {"name": "subject", "label": "Subject", "kind": "text", "default": "FlowForge Report"},
            {"name": "body", "label": "Body (text or HTML)", "kind": "textarea", "default": "{{ $json.message }}"},
            {"name": "attach_binary_property", "label": "Attach binary property (optional, e.g. data)", "kind": "text", "default": ""},
        ],
    },
    {
        "type": "db_query",
        "label": "Database Query (Read-Only Guard)",
        "category": "Actions",
        "color": "#059669",
        "icon": "⛁",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Parameterized SQL query (SQLite or SQLAlchemy DB URL) with an enforced read-only safety toggle.",
        "fields": [
            {"name": "connection_url", "label": "SQLite workspace filename or SQLAlchemy URL", "kind": "text", "default": "ops_log.db"},
            {"name": "read_only", "label": "Read-only mode (blocks INSERT/UPDATE/DELETE/DROP)", "kind": "boolean", "default": True},
            {"name": "query", "label": "Parameterized SQL query (? placeholders)", "kind": "code", "default": "SELECT 1 AS ok"},
            {"name": "params", "label": "Params JSON array", "kind": "json", "default": "[]"},
        ],
    },
]

INTEGRATION_TYPES = {s["type"] for s in INTEGRATION_NODE_SPECS}
_WRITE_SQL_RE = re.compile(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|TRUNCATE|ATTACH|DETACH|VACUUM|PRAGMA\s+\w+\s*=)\b", re.I)


def _send_smtp_sync(
    host: str,
    port: int,
    use_tls: bool,
    username: str,
    password: str,
    msg: EmailMessage,
) -> None:
    if port == 465:
        with smtplib.SMTP_SSL(host, port, timeout=15) as srv:
            if username:
                srv.login(username, password)
            srv.send_message(msg)
    else:
        with smtplib.SMTP(host, port, timeout=15) as srv:
            srv.ehlo()
            if use_tls:
                srv.starttls()
                srv.ehlo()
            if username:
                srv.login(username, password)
            srv.send_message(msg)


async def execute_integration_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    store: Any = None,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
) -> dict[str, list[dict[str, Any]]]:
    ntype = node["type"]
    cfg = node.get("config") or {}

    def _res(val: Any, item: dict[str, Any], idx: int = 0, field_name: str = "") -> Any:
        return resolve_value(
            val, item, node_outputs, secrets_map, items=items, run_index=idx, workflow=workflow, execution_id=execution_id, field_name=field_name
        )

    if ntype == "smtp_send":
        host = str(cfg.get("host") or "localhost").strip()
        port = int(cfg.get("port") or 587)
        use_tls = bool(cfg.get("use_tls", True))
        username = str(cfg.get("username") or "").strip()
        password = str(cfg.get("password") or "")
        cred_ref = str(cfg.get("credential") or "").strip()
        if cred_ref and store is not None:
            cred = store.get_credential(cred_ref)
            if not cred:
                raise ValueError(f"SMTP credential not found: {cred_ref}")
            cdata = cred["data"]
            host = str(cdata.get("host") or host)
            port = int(cdata.get("port") or port)
            username = str(cdata.get("username") or username)
            password = str(cdata.get("password") or password)
            if "use_tls" in cdata:
                use_tls = bool(cdata["use_tls"])

        attach_prop = str(cfg.get("attach_binary_property") or "").strip()
        out = []
        for idx, it in enumerate(items):
            pw = str(_res(password, it, idx, "password"))
            from_addr = str(_res(cfg.get("from_addr", "flowforge@localhost"), it, idx, "from_addr")).strip()
            to_addr = str(_res(cfg.get("to_addr", ""), it, idx, "to_addr")).strip()
            if not to_addr:
                raise ValueError("Send Email (SMTP) requires a non-empty to_addr")
            subject = str(_res(cfg.get("subject", "FlowForge Notification"), it, idx, "subject"))
            body = str(_res(cfg.get("body", ""), it, idx, "body"))

            msg = EmailMessage()
            msg["From"] = from_addr
            msg["To"] = to_addr
            msg["Subject"] = subject
            if "<html" in body.lower() or "<p>" in body.lower():
                msg.set_content(re.sub(r"<[^>]+>", "", body))
                msg.add_alternative(body, subtype="html")
            else:
                msg.set_content(body)

            if attach_prop:
                bmeta = (it.get("binary") or {}).get(attach_prop)
                if bmeta and bmeta.get("ref"):
                    bpath = resolve_binary_ref(bmeta["ref"])
                    maintype, _, subtype = (bmeta.get("mime_type") or "application/octet-stream").partition("/")
                    msg.add_attachment(bpath.read_bytes(), maintype=maintype, subtype=subtype or "octet-stream", filename=bmeta.get("file_name", bpath.name))

            await asyncio.to_thread(_send_smtp_sync, host, port, use_tls, username, pw, msg)
            out.append({**it, "email_sent": True, "to": to_addr, "subject": subject})
        return {"main": out}

    if ntype == "db_query":
        conn_url = str(cfg.get("connection_url") or "ops_log.db").strip()
        read_only = bool(cfg.get("read_only", True))
        query = str(cfg.get("query") or "").strip()
        if not query:
            raise ValueError("Database Query requires a SQL statement")
        if read_only and _WRITE_SQL_RE.search(query):
            raise ValueError("Database Query blocked: write/DDL statement forbidden while read_only=True")

        raw_params = cfg.get("params", "[]")
        params_tpl = json.loads(raw_params) if isinstance(raw_params, str) and raw_params.strip() else (raw_params or [])

        # SQLite workspace file (default local path)
        WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
        db_file = WORKSPACE_DIR / Path(conn_url.replace("sqlite:///", "")).name
        conn = sqlite3.connect(db_file)
        conn.row_factory = sqlite3.Row
        try:
            out = []
            is_select = query.lstrip().upper().startswith(("SELECT", "PRAGMA", "WITH"))
            exec_items = items[:1] if (is_select and not params_tpl) else items
            for idx, it in enumerate(exec_items):
                r_params = _res(params_tpl, it, idx, "params")
                if not isinstance(r_params, list):
                    r_params = [r_params]
                cur = conn.execute(query, tuple(r_params))
                if is_select:
                    for row in cur.fetchall():
                        out.append(dict(row))
                else:
                    out.append({**it, "db_rowcount": cur.rowcount})
            if not read_only:
                conn.commit()
            return {"main": out}
        finally:
            conn.close()

    raise ValueError(f"Unknown integration node type: {ntype}")
