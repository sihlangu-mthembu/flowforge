"""B3 Priority Integrations: SMTP, Read-Only-Guarded DB Query, Microsoft Graph, Google Workspace, SFTP/FTP & Folder Watcher."""

from __future__ import annotations

import asyncio
import base64
import ftplib
import io
import json
import re
import shutil
import smtplib
import sqlite3
from email.message import EmailMessage
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx

from flowforge.binary import resolve_binary_ref, save_binary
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
            {"name": "body", "label": "Body (text, Markdown, or HTML)", "kind": "textarea", "default": "{{ $json.message }}"},
            {"name": "mode", "label": "Mode (send, reply, or forward)", "kind": "select", "options": ["send", "reply", "forward"], "default": "send"},
            {"name": "in_reply_to", "label": "In-Reply-To Message-ID (for reply/forward threading)", "kind": "text", "default": ""},
            {"name": "references", "label": "References header (for reply/forward threading)", "kind": "text", "default": ""},
            {"name": "markdown_body", "label": "Render body as Markdown -> HTML", "kind": "boolean", "default": False},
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
    {
        "type": "ms_graph",
        "label": "Microsoft Graph (M365)",
        "category": "Actions",
        "color": "#2563eb",
        "icon": "⊞",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Microsoft 365 via OAuth2: Outlook mail, Teams channel messages/cards, OneDrive/SharePoint files & Excel Online.",
        "fields": [
            {"name": "credential", "label": "OAuth2 / Bearer credential name (or leave blank to use access_token)", "kind": "text", "default": ""},
            {"name": "access_token", "label": "Access Token override (e.g. {{ $secret.MS_GRAPH_TOKEN }})", "kind": "text", "default": ""},
            {
                "name": "operation",
                "label": "Operation",
                "kind": "select",
                "options": [
                    "outlook_list_mail",
                    "outlook_shared_mailbox_list",
                    "outlook_send_mail",
                    "teams_post_message",
                    "onedrive_list_files",
                    "onedrive_upload_file",
                    "sharepoint_watch_folder",
                    "sharepoint_download_file",
                    "sharepoint_upload_file",
                    "excel_append_row",
                ],
                "default": "outlook_list_mail",
            },
            {"name": "shared_mailbox", "label": "Shared Mailbox email (outlook_shared_mailbox_list)", "kind": "text", "default": ""},
            {"name": "site_id", "label": "SharePoint Site ID (optional — defaults to root /me/drive if blank)", "kind": "text", "default": ""},
            {"name": "to_addr", "label": "Outlook To email (outlook_send_mail)", "kind": "text", "default": ""},
            {"name": "subject", "label": "Email subject", "kind": "text", "default": ""},
            {"name": "body", "label": "Message / email body", "kind": "textarea", "default": "{{ $json.message }}"},
            {"name": "team_id", "label": "Teams Team ID (teams_post_message)", "kind": "text", "default": ""},
            {"name": "channel_id", "label": "Teams Channel ID", "kind": "text", "default": ""},
            {"name": "drive_path", "label": "OneDrive folder or file path (e.g. Reports/daily.csv)", "kind": "text", "default": ""},
            {"name": "binary_property", "label": "Binary property to upload (onedrive_upload_file)", "kind": "text", "default": "data"},
            {"name": "workbook_id", "label": "Excel Workbook Item ID (excel_append_row)", "kind": "text", "default": ""},
            {"name": "table_name", "label": "Excel Table Name (excel_append_row)", "kind": "text", "default": "Table1"},
            {"name": "row_values", "label": "Excel row JSON array (e.g. [\"INV-1\", 100])", "kind": "json", "default": "[]"},
            {"name": "api_base_url", "label": "Graph API base URL (default https://graph.microsoft.com/v1.0)", "kind": "text", "default": "https://graph.microsoft.com/v1.0"},
        ],
    },
    {
        "type": "google_workspace",
        "label": "Google Workspace (Gmail/Drive/Sheets)",
        "category": "Actions",
        "color": "#ea4335",
        "icon": "G",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Google OAuth2 connector for Gmail, Google Drive, Google Sheets & Google Calendar.",
        "fields": [
            {"name": "credential", "label": "OAuth2 / Bearer credential name", "kind": "text", "default": ""},
            {"name": "access_token", "label": "Access Token override (e.g. {{ $secret.GOOGLE_TOKEN }})", "kind": "text", "default": ""},
            {
                "name": "operation",
                "label": "Operation",
                "kind": "select",
                "options": [
                    "gmail_list_messages",
                    "gmail_send_message",
                    "drive_list_files",
                    "sheets_read_range",
                    "sheets_append_row",
                    "calendar_list_events",
                ],
                "default": "gmail_list_messages",
            },
            {"name": "query", "label": "Search query (Gmail q / Drive q)", "kind": "text", "default": ""},
            {"name": "to_addr", "label": "Gmail To email (gmail_send_message)", "kind": "text", "default": ""},
            {"name": "subject", "label": "Gmail subject", "kind": "text", "default": ""},
            {"name": "body", "label": "Gmail body", "kind": "textarea", "default": "{{ $json.message }}"},
            {"name": "spreadsheet_id", "label": "Sheets Spreadsheet ID", "kind": "text", "default": ""},
            {"name": "range", "label": "Sheets A1 range (e.g. Sheet1!A1:D10)", "kind": "text", "default": "Sheet1!A1:Z100"},
            {"name": "row_values", "label": "Sheets append row JSON array", "kind": "json", "default": "[]"},
            {"name": "calendar_id", "label": "Calendar ID (default primary)", "kind": "text", "default": "primary"},
            {"name": "api_base_url", "label": "Optional API base URL override (for local mock testing)", "kind": "text", "default": ""},
        ],
    },
    {
        "type": "sftp_transfer",
        "label": "SFTP / FTP File Transfer",
        "category": "Actions",
        "color": "#0284c7",
        "icon": "⇄",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "List, download (as binary ref), or upload files via SFTP, FTP/FTPS, or local_mirror custodian dropbox.",
        "fields": [
            {"name": "protocol", "label": "Protocol", "kind": "select", "options": ["sftp", "ftp", "ftps", "local_mirror"], "default": "sftp"},
            {"name": "host", "label": "Host (or workspace subfolder for local_mirror)", "kind": "text", "default": "custodian_drop"},
            {"name": "port", "label": "Port (22 SFTP / 21 FTP)", "kind": "number", "default": 22},
            {"name": "username", "label": "Username", "kind": "text", "default": ""},
            {"name": "password", "label": "Password (use {{ $secret.SFTP_PASS }})", "kind": "text", "default": ""},
            {"name": "operation", "label": "Operation", "kind": "select", "options": ["list", "download", "upload"], "default": "list"},
            {"name": "remote_path", "label": "Remote directory or file path", "kind": "text", "default": "/"},
            {"name": "binary_property", "label": "Binary property (download target / upload source)", "kind": "text", "default": "data"},
        ],
    },
    {
        "type": "folder_watcher",
        "label": "Folder Watcher (New/Changed Files)",
        "category": "Triggers",
        "color": "#14b8a6",
        "icon": "📂",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Stateful local folder poller inside data/workspace/ — remembers seen files in SQLite and emits newly added/changed files as binary refs.",
        "fields": [
            {"name": "folder", "label": "Folder path inside data/workspace/ (e.g. inbox)", "kind": "text", "default": "inbox"},
            {"name": "glob_pattern", "label": "Glob pattern (e.g. *.csv, *.pdf, *)", "kind": "text", "default": "*"},
            {"name": "state_key", "label": "Poller state key (optional — defaults to node id)", "kind": "text", "default": ""},
            {"name": "attach_binary", "label": "Attach matched files as binary.data", "kind": "boolean", "default": True},
        ],
    },
]

INTEGRATION_TYPES = {s["type"] for s in INTEGRATION_NODE_SPECS}
_WRITE_SQL_RE = re.compile(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|TRUNCATE|ATTACH|DETACH|VACUUM|PRAGMA\s+\w+\s*=)\b", re.I)

_MS_GRAPH_WRITE_OPS = {
    "outlook_send_mail",
    "teams_post_message",
    "onedrive_upload_file",
    "sharepoint_upload_file",
    "excel_append_row",
}
_GOOGLE_WRITE_OPS = {"gmail_send_message", "sheets_append_row"}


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


async def _resolve_oauth_token(cred_ref: str, explicit_token: str, store: Any) -> str:
    if explicit_token:
        return explicit_token.strip()
    if cred_ref and store is not None:
        cred = store.get_credential(cred_ref)
        if not cred:
            raise ValueError(f"Credential not found: {cred_ref}")
        cdata = cred["data"]
        rps = float(cdata.get("rate_limit_rps") or 0)
        rpd = int(cdata.get("rate_limit_rpd") or 0)
        if rps > 0 or rpd > 0:
            from flowforge.rate_limit import acquire_credential_slot

            await acquire_credential_slot(store, cred["id"], rps=rps, rpd=rpd)
        token = str(cdata.get("access_token") or cdata.get("token") or "").strip()
        if not token and cdata.get("refresh_token") and cdata.get("token_url"):
            async with httpx.AsyncClient(timeout=15.0) as client:
                r = await client.post(
                    cdata["token_url"],
                    data={
                        "grant_type": "refresh_token",
                        "refresh_token": cdata["refresh_token"],
                        "client_id": cdata.get("client_id", ""),
                        "client_secret": cdata.get("client_secret", ""),
                    },
                )
                r.raise_for_status()
                token = str(r.json().get("access_token") or "").strip()
                if token:
                    cdata["access_token"] = token
                    store.save_credential(cred["name"], cred["kind"], cdata, cred_id=cred["id"])
        if token:
            return token
    raise ValueError("OAuth2 / Bearer access token is required (configure a credential or access_token).")


def _safe_mirror_path(root_sub: str, remote_path: str) -> Path:
    WORKSPACE_DIR.mkdir(parents=True, exist_ok=True)
    clean_root = re.sub(r"[^A-Za-z0-9_\-]", "_", (root_sub or "custodian_drop").strip()) or "custodian_drop"
    base = (WORKSPACE_DIR / clean_root).resolve()
    base.mkdir(parents=True, exist_ok=True)
    rel = (remote_path or "").lstrip("/\\")
    target = (base / rel).resolve() if rel else base
    if base not in target.parents and target != base:
        raise ValueError("Path traversal outside local_mirror root is forbidden")
    return target


async def execute_integration_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    store: Any = None,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
    simulate: bool = False,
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
            mode = str(cfg.get("mode") or "send").lower()
            in_reply_to = str(_res(cfg.get("in_reply_to", ""), it, idx, "in_reply_to")).strip()
            references = str(_res(cfg.get("references", ""), it, idx, "references")).strip()
            md_body = bool(cfg.get("markdown_body", False))

            if mode == "reply" and not subject.lower().startswith("re:"):
                subject = f"Re: {subject}"
            elif mode == "forward" and not subject.lower().startswith("fwd:"):
                subject = f"Fwd: {subject}"

            msg = EmailMessage()
            msg["From"] = from_addr
            msg["To"] = to_addr
            msg["Subject"] = subject
            if in_reply_to:
                msg["In-Reply-To"] = in_reply_to
                refs_merged = f"{references} {in_reply_to}".strip() if references and in_reply_to not in references else (references or in_reply_to)
                msg["References"] = refs_merged
            elif references:
                msg["References"] = references

            if md_body:
                from flowforge.email_triggers import markdown_to_html

                html_ver = markdown_to_html(body)
                msg.set_content(body)
                msg.add_alternative(html_ver, subtype="html")
            elif "<html" in body.lower() or "<p>" in body.lower():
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

    # --- B3: Microsoft Graph (Outlook, Teams, OneDrive, Excel Online) ---
    if ntype == "ms_graph":
        op = str(cfg.get("operation") or "outlook_list_mail")
        cred_ref = str(cfg.get("credential") or "").strip()
        base_url = str(cfg.get("api_base_url") or "https://graph.microsoft.com/v1.0").rstrip("/")
        bprop = str(cfg.get("binary_property") or "data").strip()

        if simulate and op in _MS_GRAPH_WRITE_OPS:
            return {
                "main": [
                    {
                        **it,
                        "simulated": True,
                        "would_do": f"Microsoft Graph {op}",
                        "to": str(_res(cfg.get("to_addr", ""), it, idx, "to_addr")),
                        "subject": str(_res(cfg.get("subject", ""), it, idx, "subject")),
                        "body": str(_res(cfg.get("body", ""), it, idx, "body")),
                    }
                    for idx, it in enumerate(items)
                ]
            }

        out = []
        async with httpx.AsyncClient(timeout=20.0) as client:
            for idx, it in enumerate(items):
                explicit_tok = str(_res(cfg.get("access_token", ""), it, idx, "access_token")).strip()
                token = await _resolve_oauth_token(cred_ref, explicit_tok, store)
                headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

                if op == "outlook_list_mail":
                    r = await client.get(f"{base_url}/me/messages?$top=10", headers=headers)
                    r.raise_for_status()
                    out.append({**it, "ms_graph_op": op, "messages": r.json().get("value", [])})
                elif op == "outlook_shared_mailbox_list":
                    mbox = str(_res(cfg.get("shared_mailbox", ""), it, idx, "shared_mailbox")).strip()
                    if not mbox:
                        raise ValueError("outlook_shared_mailbox_list requires shared_mailbox")
                    r = await client.get(
                        f"{base_url}/users/{quote(mbox)}/mailFolders/Inbox/messages?$top=20",
                        headers=headers,
                    )
                    r.raise_for_status()
                    out.append({**it, "ms_graph_op": op, "shared_mailbox": mbox, "messages": r.json().get("value", [])})
                elif op == "outlook_send_mail":
                    to_addr = str(_res(cfg.get("to_addr", ""), it, idx, "to_addr")).strip()
                    subj = str(_res(cfg.get("subject", "FlowForge Notice"), it, idx, "subject"))
                    body = str(_res(cfg.get("body", ""), it, idx, "body"))
                    payload = {
                        "message": {
                            "subject": subj,
                            "body": {"contentType": "Text", "content": body},
                            "toRecipients": [{"emailAddress": {"address": to_addr}}],
                        }
                    }
                    r = await client.post(f"{base_url}/me/sendMail", headers=headers, json=payload)
                    r.raise_for_status()
                    out.append({**it, "ms_graph_op": op, "sent": True, "to": to_addr, "subject": subj})
                elif op == "teams_post_message":
                    tid = str(_res(cfg.get("team_id", ""), it, idx, "team_id")).strip()
                    cid = str(_res(cfg.get("channel_id", ""), it, idx, "channel_id")).strip()
                    body = str(_res(cfg.get("body", ""), it, idx, "body"))
                    r = await client.post(
                        f"{base_url}/teams/{quote(tid)}/channels/{quote(cid)}/messages",
                        headers=headers,
                        json={"body": {"content": body}},
                    )
                    r.raise_for_status()
                    out.append({**it, "ms_graph_op": op, "teams_response": r.json() if r.content else {"ok": True}})
                elif op == "onedrive_list_files":
                    dpath = str(_res(cfg.get("drive_path", ""), it, idx, "drive_path")).strip().strip("/")
                    url = f"{base_url}/me/drive/root:/{quote(dpath)}:/children" if dpath else f"{base_url}/me/drive/root/children"
                    r = await client.get(url, headers=headers)
                    r.raise_for_status()
                    out.append({**it, "ms_graph_op": op, "files": r.json().get("value", [])})
                elif op == "onedrive_upload_file":
                    dpath = str(_res(cfg.get("drive_path", "upload.bin"), it, idx, "drive_path")).strip().strip("/")
                    bmeta = (it.get("binary") or {}).get(bprop)
                    if not bmeta or not bmeta.get("ref"):
                        raise ValueError(f"OneDrive upload requires binary.{bprop}")
                    raw_bytes = resolve_binary_ref(bmeta["ref"]).read_bytes()
                    r = await client.put(
                        f"{base_url}/me/drive/root:/{quote(dpath)}:/content",
                        headers={"Authorization": f"Bearer {token}", "Content-Type": bmeta.get("mime_type", "application/octet-stream")},
                        content=raw_bytes,
                    )
                    r.raise_for_status()
                    out.append({**it, "ms_graph_op": op, "uploaded": dpath, "drive_item": r.json() if r.content else {"ok": True}})
                elif op == "sharepoint_watch_folder":
                    site_id = str(_res(cfg.get("site_id", ""), it, idx, "site_id")).strip()
                    dpath = str(_res(cfg.get("drive_path", ""), it, idx, "drive_path")).strip().strip("/")
                    drive_root = f"{base_url}/sites/{quote(site_id)}/drive" if site_id else f"{base_url}/me/drive"
                    url = f"{drive_root}/root:/{quote(dpath)}:/children" if dpath else f"{drive_root}/root/children"
                    r = await client.get(url, headers=headers)
                    r.raise_for_status()
                    entries = r.json().get("value", [])
                    skey = f"sp_watch:{node.get('id', 'sp')}:{site_id}:{dpath}"
                    seen = (store.get_poll_state(skey) or {}).get("seen", {}) if store is not None else {}
                    new_files = []
                    updated_seen = dict(seen)
                    for entry in entries:
                        fid = str(entry.get("id") or entry.get("name") or "")
                        sig = str(entry.get("eTag") or entry.get("lastModifiedDateTime") or entry.get("size") or "")
                        if fid and seen.get(fid) != sig:
                            new_files.append(entry)
                            updated_seen[fid] = sig
                    if store is not None:
                        store.set_poll_state(skey, {"seen": updated_seen})
                    out.append({**it, "ms_graph_op": op, "drive_path": dpath, "new_files": new_files, "count": len(new_files)})
                elif op == "sharepoint_download_file":
                    site_id = str(_res(cfg.get("site_id", ""), it, idx, "site_id")).strip()
                    dpath = str(_res(cfg.get("drive_path", ""), it, idx, "drive_path")).strip().strip("/")
                    if not dpath:
                        raise ValueError("sharepoint_download_file requires drive_path")
                    drive_root = f"{base_url}/sites/{quote(site_id)}/drive" if site_id else f"{base_url}/me/drive"
                    r = await client.get(f"{drive_root}/root:/{quote(dpath)}:/content", headers={"Authorization": f"Bearer {token}"})
                    r.raise_for_status()
                    fname = Path(dpath).name or "download.bin"
                    bmeta = save_binary(execution_id or "adhoc", r.content, fname, r.headers.get("content-type"))
                    bins = dict(it.get("binary") or {})
                    bins[bprop] = bmeta
                    out.append({**it, "ms_graph_op": op, "downloaded": dpath, "file_name": fname, "size": bmeta["size"], "binary": bins})
                elif op == "sharepoint_upload_file":
                    site_id = str(_res(cfg.get("site_id", ""), it, idx, "site_id")).strip()
                    dpath = str(_res(cfg.get("drive_path", "upload.bin"), it, idx, "drive_path")).strip().strip("/")
                    bmeta = (it.get("binary") or {}).get(bprop)
                    if not bmeta or not bmeta.get("ref"):
                        raise ValueError(f"SharePoint upload requires binary.{bprop}")
                    raw_bytes = resolve_binary_ref(bmeta["ref"]).read_bytes()
                    drive_root = f"{base_url}/sites/{quote(site_id)}/drive" if site_id else f"{base_url}/me/drive"
                    r = await client.put(
                        f"{drive_root}/root:/{quote(dpath)}:/content",
                        headers={"Authorization": f"Bearer {token}", "Content-Type": bmeta.get("mime_type", "application/octet-stream")},
                        content=raw_bytes,
                    )
                    r.raise_for_status()
                    out.append({**it, "ms_graph_op": op, "uploaded": dpath, "site_id": site_id, "drive_item": r.json() if r.content else {"ok": True}})
                elif op == "excel_append_row":
                    wb_id = str(_res(cfg.get("workbook_id", ""), it, idx, "workbook_id")).strip()
                    tname = str(_res(cfg.get("table_name", "Table1"), it, idx, "table_name")).strip()
                    raw_row = cfg.get("row_values", "[]")
                    row_tpl = json.loads(raw_row) if isinstance(raw_row, str) and raw_row.strip() else (raw_row or [])
                    row_vals = _res(row_tpl, it, idx, "row_values")
                    r = await client.post(
                        f"{base_url}/me/drive/items/{quote(wb_id)}/workbook/tables/{quote(tname)}/rows/add",
                        headers=headers,
                        json={"values": [row_vals if isinstance(row_vals, list) else [row_vals]]},
                    )
                    r.raise_for_status()
                    out.append({**it, "ms_graph_op": op, "excel_result": r.json() if r.content else {"ok": True}})
                else:
                    raise ValueError(f"Unknown Microsoft Graph operation: {op}")
        return {"main": out}

    # --- B3: Google Workspace (Gmail, Drive, Sheets, Calendar) ---
    if ntype == "google_workspace":
        op = str(cfg.get("operation") or "gmail_list_messages")
        cred_ref = str(cfg.get("credential") or "").strip()
        override_base = str(cfg.get("api_base_url") or "").rstrip("/")

        if simulate and op in _GOOGLE_WRITE_OPS:
            return {
                "main": [
                    {
                        **it,
                        "simulated": True,
                        "would_do": f"Google Workspace {op}",
                        "to": str(_res(cfg.get("to_addr", ""), it, idx, "to_addr")),
                        "subject": str(_res(cfg.get("subject", ""), it, idx, "subject")),
                        "spreadsheet_id": str(_res(cfg.get("spreadsheet_id", ""), it, idx, "spreadsheet_id")),
                    }
                    for idx, it in enumerate(items)
                ]
            }

        out = []
        async with httpx.AsyncClient(timeout=20.0) as client:
            for idx, it in enumerate(items):
                explicit_tok = str(_res(cfg.get("access_token", ""), it, idx, "access_token")).strip()
                token = await _resolve_oauth_token(cred_ref, explicit_tok, store)
                headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

                if op == "gmail_list_messages":
                    base = override_base or "https://gmail.googleapis.com"
                    q = str(_res(cfg.get("query", ""), it, idx, "query")).strip()
                    r = await client.get(f"{base}/gmail/v1/users/me/messages", headers=headers, params={"q": q} if q else {})
                    r.raise_for_status()
                    out.append({**it, "google_op": op, "messages": r.json().get("messages", [])})
                elif op == "gmail_send_message":
                    base = override_base or "https://gmail.googleapis.com"
                    to_addr = str(_res(cfg.get("to_addr", ""), it, idx, "to_addr")).strip()
                    subj = str(_res(cfg.get("subject", "FlowForge Notice"), it, idx, "subject"))
                    body = str(_res(cfg.get("body", ""), it, idx, "body"))
                    raw_mime = f"To: {to_addr}\r\nSubject: {subj}\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n{body}"
                    raw_b64 = base64.urlsafe_b64encode(raw_mime.encode("utf-8")).decode("ascii")
                    r = await client.post(f"{base}/gmail/v1/users/me/messages/send", headers=headers, json={"raw": raw_b64})
                    r.raise_for_status()
                    out.append({**it, "google_op": op, "gmail_response": r.json() if r.content else {"ok": True}})
                elif op == "drive_list_files":
                    base = override_base or "https://www.googleapis.com"
                    q = str(_res(cfg.get("query", ""), it, idx, "query")).strip()
                    r = await client.get(f"{base}/drive/v3/files", headers=headers, params={"q": q} if q else {})
                    r.raise_for_status()
                    out.append({**it, "google_op": op, "files": r.json().get("files", [])})
                elif op == "sheets_read_range":
                    base = override_base or "https://sheets.googleapis.com"
                    sid = str(_res(cfg.get("spreadsheet_id", ""), it, idx, "spreadsheet_id")).strip()
                    rng = str(_res(cfg.get("range", "Sheet1!A1:Z100"), it, idx, "range")).strip()
                    r = await client.get(f"{base}/v4/spreadsheets/{quote(sid)}/values/{quote(rng)}", headers=headers)
                    r.raise_for_status()
                    out.append({**it, "google_op": op, "values": r.json().get("values", [])})
                elif op == "sheets_append_row":
                    base = override_base or "https://sheets.googleapis.com"
                    sid = str(_res(cfg.get("spreadsheet_id", ""), it, idx, "spreadsheet_id")).strip()
                    rng = str(_res(cfg.get("range", "Sheet1!A1"), it, idx, "range")).strip()
                    raw_row = cfg.get("row_values", "[]")
                    row_tpl = json.loads(raw_row) if isinstance(raw_row, str) and raw_row.strip() else (raw_row or [])
                    row_vals = _res(row_tpl, it, idx, "row_values")
                    r = await client.post(
                        f"{base}/v4/spreadsheets/{quote(sid)}/values/{quote(rng)}:append",
                        headers=headers,
                        params={"valueInputOption": "USER_ENTERED"},
                        json={"values": [row_vals if isinstance(row_vals, list) else [row_vals]]},
                    )
                    r.raise_for_status()
                    out.append({**it, "google_op": op, "sheets_response": r.json() if r.content else {"ok": True}})
                elif op == "calendar_list_events":
                    base = override_base or "https://www.googleapis.com"
                    cal_id = str(_res(cfg.get("calendar_id", "primary"), it, idx, "calendar_id")).strip()
                    r = await client.get(f"{base}/calendar/v3/calendars/{quote(cal_id)}/events", headers=headers)
                    r.raise_for_status()
                    out.append({**it, "google_op": op, "events": r.json().get("items", [])})
                else:
                    raise ValueError(f"Unknown Google Workspace operation: {op}")
        return {"main": out}

    # --- B3: SFTP / FTP / Local Mirror File Transfer ---
    if ntype == "sftp_transfer":
        proto = str(cfg.get("protocol") or "sftp").lower()
        host = str(cfg.get("host") or "").strip()
        port = int(cfg.get("port") or (22 if proto == "sftp" else 21))
        username = str(cfg.get("username") or "").strip()
        op = str(cfg.get("operation") or "list").lower()
        bprop = str(cfg.get("binary_property") or "data").strip()

        if simulate and op == "upload":
            return {
                "main": [
                    {
                        **it,
                        "simulated": True,
                        "would_do": f"{proto.upper()} upload",
                        "host": host,
                        "remote_path": str(_res(cfg.get("remote_path", "/"), it, idx, "remote_path")),
                    }
                    for idx, it in enumerate(items)
                ]
            }

        out = []
        for idx, it in enumerate(items):
            rpath = str(_res(cfg.get("remote_path", "/"), it, idx, "remote_path")).strip()
            pw = str(_res(cfg.get("password", ""), it, idx, "password"))

            if proto == "local_mirror":
                target = _safe_mirror_path(host or "custodian_drop", rpath)
                if op == "list":
                    entries = sorted(p.name for p in target.iterdir()) if target.is_dir() else []
                    out.append({**it, "protocol": proto, "remote_path": rpath, "files": entries})
                elif op == "download":
                    if not target.is_file():
                        raise FileNotFoundError(f"Mirror file not found: {rpath}")
                    bmeta = save_binary(execution_id or "adhoc", target.read_bytes(), target.name)
                    out.append({**it, "protocol": proto, "file_name": target.name, "binary": {bprop: bmeta}})
                elif op == "upload":
                    bmeta = (it.get("binary") or {}).get(bprop)
                    if not bmeta or not bmeta.get("ref"):
                        raise ValueError(f"SFTP/mirror upload requires binary.{bprop}")
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(resolve_binary_ref(bmeta["ref"]), target)
                    out.append({**it, "protocol": proto, "uploaded": rpath, "bytes": target.stat().st_size})
                else:
                    raise ValueError(f"Unknown SFTP operation: {op}")

            elif proto in ("ftp", "ftps"):
                def _ftp_run() -> dict[str, Any]:
                    cls = ftplib.FTP_TLS if proto == "ftps" else ftplib.FTP
                    with cls() as ftp:
                        ftp.connect(host, port, timeout=15)
                        ftp.login(username or "anonymous", pw or "anonymous@")
                        if proto == "ftps" and hasattr(ftp, "prot_p"):
                            ftp.prot_p()
                        if op == "list":
                            return {"files": ftp.nlst(rpath)}
                        if op == "download":
                            buf = io.BytesIO()
                            ftp.retrbinary(f"RETR {rpath}", buf.write)
                            return {"bytes": buf.getvalue()}
                        if op == "upload":
                            bmeta = (it.get("binary") or {}).get(bprop)
                            if not bmeta or not bmeta.get("ref"):
                                raise ValueError(f"FTP upload requires binary.{bprop}")
                            raw = resolve_binary_ref(bmeta["ref"]).read_bytes()
                            ftp.storbinary(f"STOR {rpath}", io.BytesIO(raw))
                            return {"uploaded": rpath, "bytes": len(raw)}
                        raise ValueError(f"Unknown FTP operation: {op}")

                res = await asyncio.to_thread(_ftp_run)
                if op == "download":
                    fname = Path(rpath).name or "download.bin"
                    bmeta = save_binary(execution_id or "adhoc", res["bytes"], fname)
                    out.append({**it, "protocol": proto, "file_name": fname, "binary": {bprop: bmeta}})
                else:
                    out.append({**it, "protocol": proto, **res})

            elif proto == "sftp":
                try:
                    import paramiko  # type: ignore
                except ImportError as exc:
                    raise ImportError(
                        "paramiko is not installed for SSH SFTP. Run `pip install paramiko` or use protocol='ftp'/'local_mirror'."
                    ) from exc

                def _sftp_run() -> dict[str, Any]:
                    transport = paramiko.Transport((host, port))
                    try:
                        transport.connect(username=username, password=pw)
                        sftp = paramiko.SFTPClient.from_transport(transport)
                        try:
                            if op == "list":
                                return {"files": sftp.listdir(rpath)}
                            if op == "download":
                                with sftp.open(rpath, "rb") as rf:
                                    return {"bytes": rf.read()}
                            if op == "upload":
                                bmeta = (it.get("binary") or {}).get(bprop)
                                if not bmeta or not bmeta.get("ref"):
                                    raise ValueError(f"SFTP upload requires binary.{bprop}")
                                raw = resolve_binary_ref(bmeta["ref"]).read_bytes()
                                with sftp.open(rpath, "wb") as wf:
                                    wf.write(raw)
                                return {"uploaded": rpath, "bytes": len(raw)}
                            raise ValueError(f"Unknown SFTP operation: {op}")
                        finally:
                            sftp.close()
                    finally:
                        transport.close()

                res = await asyncio.to_thread(_sftp_run)
                if op == "download":
                    fname = Path(rpath).name or "download.bin"
                    bmeta = save_binary(execution_id or "adhoc", res["bytes"], fname)
                    out.append({**it, "protocol": proto, "file_name": fname, "binary": {bprop: bmeta}})
                else:
                    out.append({**it, "protocol": proto, **res})
            else:
                raise ValueError(f"Unsupported transfer protocol: {proto}")
        return {"main": out}

    # --- B3: Stateful Folder Watcher (remembers seen files in SQLite poll_state) ---
    if ntype == "folder_watcher":
        folder_sub = str(cfg.get("folder") or "inbox").strip()
        pattern = str(cfg.get("glob_pattern") or "*").strip() or "*"
        state_key = str(cfg.get("state_key") or f"folder_watcher:{node.get('id', 'default')}:{folder_sub}").strip()
        attach_bin = bool(cfg.get("attach_binary", True))

        target_dir = _safe_mirror_path(folder_sub, "")
        prev_seen = store.get_poll_state(state_key) if store is not None else {}
        new_seen = dict(prev_seen)
        emitted: list[dict[str, Any]] = []

        for p in sorted(target_dir.glob(pattern)):
            if not p.is_file():
                continue
            st = p.stat()
            sig = f"{st.st_mtime_ns}:{st.st_size}"
            if prev_seen.get(p.name) != sig:
                rec: dict[str, Any] = {
                    "file_name": p.name,
                    "folder": folder_sub,
                    "size": st.st_size,
                    "event": "created" if p.name not in prev_seen else "modified",
                }
                if attach_bin:
                    rec["binary"] = {"data": save_binary(execution_id or "adhoc", p.read_bytes(), p.name)}
                emitted.append(rec)
                new_seen[p.name] = sig

        if store is not None:
            store.set_poll_state(state_key, new_seen)
        return {"main": emitted}

    raise ValueError(f"Unknown integration node type: {ntype}")
