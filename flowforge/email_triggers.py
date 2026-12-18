"""U3: Email Inbound Triggers (IMAP with seen-UID SQLite state + MS Graph Mail Delta) & Markdown->HTML helper."""

from __future__ import annotations

import asyncio
import base64
import email
import html
import imaplib
import re
from email.header import decode_header
from email.policy import default as email_default_policy
from typing import Any, Callable
from urllib.parse import quote

import httpx

from flowforge.binary import save_binary
from flowforge.expressions import resolve_value

EMAIL_TRIGGER_SPECS: list[dict[str, Any]] = [
    {
        "type": "imap_trigger",
        "label": "IMAP Email Trigger",
        "category": "Triggers",
        "color": "#0ea5e9",
        "icon": "📥",
        "inputs": [],
        "outputs": ["main", "error"],
        "description": "Poll an IMAP mailbox with seen-UID SQLite state, sender/subject/attachment filters, binary attachments, and mark-read/move actions.",
        "fields": [
            {"name": "credential", "label": "IMAP/SMTP credential name (optional)", "kind": "text", "default": ""},
            {"name": "host", "label": "IMAP Host (e.g. imap.gmail.com, localhost)", "kind": "text", "default": "localhost"},
            {"name": "port", "label": "IMAP Port (993 SSL / 143 plain)", "kind": "number", "default": 993},
            {"name": "use_ssl", "label": "Use IMAP over SSL", "kind": "boolean", "default": True},
            {"name": "username", "label": "Username", "kind": "text", "default": ""},
            {"name": "password", "label": "Password (use {{ $secret.IMAP_PASS }})", "kind": "text", "default": ""},
            {"name": "folder", "label": "Mailbox folder", "kind": "text", "default": "INBOX"},
            {"name": "sender_filter", "label": "Sender contains filter (optional)", "kind": "text", "default": ""},
            {"name": "subject_filter", "label": "Subject contains filter (optional)", "kind": "text", "default": ""},
            {"name": "has_attachment", "label": "Require at least one attachment", "kind": "boolean", "default": False},
            {"name": "post_action", "label": "Action after ingesting", "kind": "select", "options": ["none", "mark_read", "move"], "default": "mark_read"},
            {"name": "move_folder", "label": "Destination folder (when post_action=move)", "kind": "text", "default": "Processed"},
            {"name": "state_key", "label": "Seen-UID state key (optional)", "kind": "text", "default": ""},
        ],
    },
    {
        "type": "ms_graph_mail_trigger",
        "label": "Microsoft Graph Mail Trigger (Delta)",
        "category": "Triggers",
        "color": "#2563eb",
        "icon": "📨",
        "inputs": [],
        "outputs": ["main", "error"],
        "description": "Poll an Outlook/M365 mailbox via Microsoft Graph delta queries, persisting deltaLink in SQLite and attaching files as binary refs.",
        "fields": [
            {"name": "credential", "label": "OAuth2 credential name (optional)", "kind": "text", "default": ""},
            {"name": "access_token", "label": "Access Token override ({{ $secret.MS_GRAPH_TOKEN }})", "kind": "text", "default": ""},
            {"name": "folder", "label": "Mail folder (e.g. inbox)", "kind": "text", "default": "inbox"},
            {"name": "sender_filter", "label": "Sender contains filter (optional)", "kind": "text", "default": ""},
            {"name": "subject_filter", "label": "Subject contains filter (optional)", "kind": "text", "default": ""},
            {"name": "has_attachment", "label": "Require at least one attachment", "kind": "boolean", "default": False},
            {"name": "state_key", "label": "Delta state key (optional)", "kind": "text", "default": ""},
            {"name": "api_base_url", "label": "Graph API base URL", "kind": "text", "default": "https://graph.microsoft.com/v1.0"},
        ],
    },
]

EMAIL_TRIGGER_TYPES = {s["type"] for s in EMAIL_TRIGGER_SPECS}

# Injectable factory for offline in-process IMAP fake/stub tests
_IMAP_CLIENT_FACTORY: Callable[[str, int, bool], Any] | None = None


def set_imap_client_factory(factory: Callable[[str, int, bool], Any] | None) -> None:
    global _IMAP_CLIENT_FACTORY
    _IMAP_CLIENT_FACTORY = factory


def _decode_mime_header(val: str | None) -> str:
    if not val:
        return ""
    parts = decode_header(val)
    out = []
    for chunk, charset in parts:
        if isinstance(chunk, bytes):
            out.append(chunk.decode(charset or "utf-8", errors="replace"))
        else:
            out.append(str(chunk))
    return "".join(out)


def markdown_to_html(md: str) -> str:
    """Lightweight zero-dependency Markdown -> HTML builder for outbound emails."""
    lines = (md or "").splitlines()
    html_lines: list[str] = []
    in_list = False

    def _inline(text: str) -> str:
        s = html.escape(text)
        s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
        s = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", s)
        s = re.sub(r"\*([^*]+)\*", r"<em>\1</em>", s)
        return s

    for raw in lines:
        s = raw.strip()
        if not s:
            if in_list:
                html_lines.append("</ul>")
                in_list = False
            continue
        if s.startswith("- ") or s.startswith("* "):
            if not in_list:
                html_lines.append("<ul>")
                in_list = True
            html_lines.append(f"<li>{_inline(s[2:])}</li>")
            continue
        if in_list:
            html_lines.append("</ul>")
            in_list = False
        m_h = re.match(r"^(#{1,3})\s+(.+)$", s)
        if m_h:
            lvl = len(m_h.group(1))
            html_lines.append(f"<h{lvl}>{_inline(m_h.group(2))}</h{lvl}>")
        else:
            html_lines.append(f"<p>{_inline(s)}</p>")

    if in_list:
        html_lines.append("</ul>")
    return "<html><body>" + "\n".join(html_lines) + "</body></html>"


def _poll_imap_sync(
    *,
    host: str,
    port: int,
    use_ssl: bool,
    username: str,
    password: str,
    folder: str,
    seen_uids: set[str],
    sender_filter: str,
    subject_filter: str,
    has_attachment: bool,
    post_action: str,
    move_folder: str,
) -> tuple[list[dict[str, Any]], set[str]]:
    if _IMAP_CLIENT_FACTORY is not None:
        client = _IMAP_CLIENT_FACTORY(host, port, use_ssl)
    else:
        client = imaplib.IMAP4_SSL(host, port) if use_ssl else imaplib.IMAP4(host, port)

    emitted: list[dict[str, Any]] = []
    new_seen = set(seen_uids)
    try:
        if username:
            client.login(username, password)
        client.select(folder or "INBOX")
        typ, data = client.uid("search", None, "ALL")
        if typ != "OK" or not data or not data[0]:
            return emitted, new_seen

        uids = [u.decode("ascii") if isinstance(u, bytes) else str(u) for u in data[0].split()]
        for uid in uids:
            if uid in new_seen:
                continue
            ftyp, fdata = client.uid("fetch", uid, "(RFC822)")
            if ftyp != "OK" or not fdata:
                continue
            raw_bytes = b""
            for part in fdata:
                if isinstance(part, tuple) and len(part) >= 2 and isinstance(part[1], (bytes, bytearray)):
                    raw_bytes = bytes(part[1])
                    break
            if not raw_bytes:
                continue

            msg = email.message_from_bytes(raw_bytes, policy=email_default_policy)
            from_hdr = _decode_mime_header(msg.get("From", ""))
            to_hdr = _decode_mime_header(msg.get("To", ""))
            subj_hdr = _decode_mime_header(msg.get("Subject", ""))
            msg_id = str(msg.get("Message-ID") or "").strip()
            in_reply_to = str(msg.get("In-Reply-To") or "").strip()
            references = str(msg.get("References") or "").strip()

            body_text = ""
            body_html = ""
            raw_attachments: list[dict[str, Any]] = []
            if msg.is_multipart():
                for sub in msg.walk():
                    cdisp = str(sub.get_content_disposition() or "").lower()
                    fname = sub.get_filename()
                    ctype = sub.get_content_type()
                    if fname or cdisp == "attachment":
                        payload = sub.get_payload(decode=True) or b""
                        raw_attachments.append({"file_name": fname or "attachment.bin", "mime_type": ctype, "bytes": payload})
                    elif ctype == "text/plain" and not body_text:
                        body_text = str(sub.get_content() or "")
                    elif ctype == "text/html" and not body_html:
                        body_html = str(sub.get_content() or "")
            else:
                body_text = str(msg.get_content() or "")

            new_seen.add(uid)
            if sender_filter and sender_filter.lower() not in from_hdr.lower():
                continue
            if subject_filter and subject_filter.lower() not in subj_hdr.lower():
                continue
            if has_attachment and not raw_attachments:
                continue

            if post_action == "mark_read":
                client.uid("store", uid, "+FLAGS", "(\\Seen)")
            elif post_action == "move" and move_folder:
                client.uid("copy", uid, move_folder)
                client.uid("store", uid, "+FLAGS", "(\\Deleted)")
                client.expunge()

            emitted.append(
                {
                    "uid": uid,
                    "folder": folder,
                    "from": from_hdr,
                    "to": to_hdr,
                    "subject": subj_hdr,
                    "message_id": msg_id,
                    "in_reply_to": in_reply_to,
                    "references": references,
                    "body_text": body_text.strip(),
                    "body_html": body_html.strip(),
                    "_raw_attachments": raw_attachments,
                }
            )
    finally:
        try:
            client.logout()
        except Exception:
            pass
    return emitted, new_seen


async def execute_email_trigger_node(
    node: dict[str, Any],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    store: Any = None,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
) -> dict[str, list[dict[str, Any]]]:
    ntype = node["type"]
    cfg = node.get("config") or {}

    def _res(val: Any, field_name: str = "") -> Any:
        return resolve_value(val, {}, node_outputs, secrets_map, workflow=workflow, execution_id=execution_id, field_name=field_name)

    if ntype == "imap_trigger":
        host = str(cfg.get("host") or "localhost").strip()
        port = int(cfg.get("port") or 993)
        use_ssl = bool(cfg.get("use_ssl", True))
        username = str(cfg.get("username") or "").strip()
        password = str(_res(cfg.get("password", ""), "password"))
        cred_ref = str(cfg.get("credential") or "").strip()
        if cred_ref and store is not None:
            cred = store.get_credential(cred_ref)
            if not cred:
                raise ValueError(f"IMAP credential not found: {cred_ref}")
            cd = cred["data"]
            host = str(cd.get("host") or host)
            port = int(cd.get("port") or port)
            username = str(cd.get("username") or username)
            password = str(cd.get("password") or password)

        folder = str(cfg.get("folder") or "INBOX").strip()
        state_key = str(cfg.get("state_key") or f"imap:{node.get('id', 'default')}:{host}:{folder}").strip()
        prev_state = store.get_poll_state(state_key) if store is not None else {}
        seen_uids = set(prev_state.get("seen_uids") or [])

        raw_msgs, new_seen = await asyncio.to_thread(
            _poll_imap_sync,
            host=host,
            port=port,
            use_ssl=use_ssl,
            username=username,
            password=password,
            folder=folder,
            seen_uids=seen_uids,
            sender_filter=str(cfg.get("sender_filter") or "").strip(),
            subject_filter=str(cfg.get("subject_filter") or "").strip(),
            has_attachment=bool(cfg.get("has_attachment", False)),
            post_action=str(cfg.get("post_action") or "mark_read"),
            move_folder=str(cfg.get("move_folder") or "Processed").strip(),
        )

        if store is not None:
            store.set_poll_state(state_key, {"seen_uids": sorted(new_seen)})

        out: list[dict[str, Any]] = []
        for m in raw_msgs:
            atts = m.pop("_raw_attachments", [])
            binaries: dict[str, Any] = {}
            att_meta: list[dict[str, Any]] = []
            for idx_a, a in enumerate(atts):
                bmeta = save_binary(execution_id or "adhoc", a["bytes"], a["file_name"], a["mime_type"])
                prop = "data" if idx_a == 0 else f"attachment_{idx_a}"
                binaries[prop] = bmeta
                att_meta.append({"property": prop, "file_name": bmeta["file_name"], "mime_type": bmeta["mime_type"], "size": bmeta["size"]})
            rec = {**m, "attachments": att_meta, "attachment_count": len(att_meta)}
            if binaries:
                rec["binary"] = binaries
            out.append(rec)
        return {"main": out}

    if ntype == "ms_graph_mail_trigger":
        from flowforge.integrations import _resolve_oauth_token

        cred_ref = str(cfg.get("credential") or "").strip()
        explicit_tok = str(_res(cfg.get("access_token", ""), "access_token")).strip()
        token = await _resolve_oauth_token(cred_ref, explicit_tok, store)
        base_url = str(cfg.get("api_base_url") or "https://graph.microsoft.com/v1.0").rstrip("/")
        folder = str(cfg.get("folder") or "inbox").strip()
        sender_filter = str(cfg.get("sender_filter") or "").strip().lower()
        subject_filter = str(cfg.get("subject_filter") or "").strip().lower()
        req_att = bool(cfg.get("has_attachment", False))

        state_key = str(cfg.get("state_key") or f"ms_graph_mail:{node.get('id', 'default')}:{folder}").strip()
        prev_state = store.get_poll_state(state_key) if store is not None else {}
        delta_link = prev_state.get("delta_link")
        seen_ids = set(prev_state.get("seen_ids") or [])

        url = delta_link or f"{base_url}/me/mailFolders/{quote(folder)}/messages/delta"
        headers = {"Authorization": f"Bearer {token}"}
        out: list[dict[str, Any]] = []
        new_delta: str | None = delta_link

        async with httpx.AsyncClient(timeout=20.0) as client:
            r = await client.get(url, headers=headers)
            r.raise_for_status()
            data = r.json()
            new_delta = data.get("@odata.deltaLink") or data.get("@odata.nextLink") or new_delta
            for msg in data.get("value") or []:
                mid = str(msg.get("id") or "")
                if mid and mid in seen_ids:
                    continue
                if mid:
                    seen_ids.add(mid)
                sender = str((((msg.get("from") or {}).get("emailAddress") or {}).get("address")) or "")
                subject = str(msg.get("subject") or "")
                has_att = bool(msg.get("hasAttachments", False))
                if sender_filter and sender_filter not in sender.lower():
                    continue
                if subject_filter and subject_filter not in subject.lower():
                    continue
                if req_att and not has_att:
                    continue

                binaries: dict[str, Any] = {}
                att_meta: list[dict[str, Any]] = []
                if has_att and mid:
                    ar = await client.get(f"{base_url}/me/messages/{quote(mid)}/attachments", headers=headers)
                    if ar.status_code == 200:
                        for idx_a, att in enumerate((ar.json().get("value") or [])):
                            cb = att.get("contentBytes")
                            if not cb:
                                continue
                            raw_b = base64.b64decode(cb)
                            bmeta = save_binary(
                                execution_id or "adhoc",
                                raw_b,
                                str(att.get("name") or f"attachment_{idx_a}.bin"),
                                str(att.get("contentType") or "application/octet-stream"),
                            )
                            prop = "data" if idx_a == 0 else f"attachment_{idx_a}"
                            binaries[prop] = bmeta
                            att_meta.append({"property": prop, "file_name": bmeta["file_name"], "size": bmeta["size"]})

                rec: dict[str, Any] = {
                    "id": mid,
                    "from": sender,
                    "subject": subject,
                    "message_id": str(msg.get("internetMessageId") or mid),
                    "body_text": str(((msg.get("body") or {}).get("content")) or ""),
                    "attachments": att_meta,
                    "attachment_count": len(att_meta),
                }
                if binaries:
                    rec["binary"] = binaries
                out.append(rec)

        if store is not None:
            store.set_poll_state(state_key, {"delta_link": new_delta, "seen_ids": sorted(seen_ids)})
        return {"main": out}

    raise ValueError(f"Unknown email trigger node type: {ntype}")
