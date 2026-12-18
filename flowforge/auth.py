"""Step 2: Real Distinct Approver Identity (Microsoft Entra ID OIDC SSO + Local OS Fallback)."""

from __future__ import annotations

import base64
import getpass
import hashlib
import hmac
import json
import os
import time
from typing import Any
from urllib.parse import urlencode

SESSION_COOKIE_NAME = "ff_entra_session"


def entra_config() -> dict[str, str]:
    """Read Microsoft Entra ID OIDC configuration from environment variables."""
    return {
        "tenant_id": (os.getenv("FLOWFORGE_ENTRA_TENANT_ID") or "").strip(),
        "client_id": (os.getenv("FLOWFORGE_ENTRA_CLIENT_ID") or "").strip(),
        "client_secret": (os.getenv("FLOWFORGE_ENTRA_CLIENT_SECRET") or "").strip(),
        "redirect_uri": (os.getenv("FLOWFORGE_ENTRA_REDIRECT_URI") or "http://localhost:8600/auth/entra/callback").strip(),
    }


def is_entra_configured() -> bool:
    cfg = entra_config()
    return bool(cfg["tenant_id"] and cfg["client_id"])


def build_entra_authorize_url(state: str, code_challenge: str) -> str:
    cfg = entra_config()
    if not (cfg["tenant_id"] and cfg["client_id"]):
        raise ValueError("Microsoft Entra ID is not configured (set FLOWFORGE_ENTRA_TENANT_ID and FLOWFORGE_ENTRA_CLIENT_ID).")
    base = f"https://login.microsoftonline.com/{cfg['tenant_id']}/oauth2/v2.0/authorize"
    params = urlencode(
        {
            "client_id": cfg["client_id"],
            "response_type": "code",
            "redirect_uri": cfg["redirect_uri"],
            "response_mode": "query",
            "scope": "openid profile email",
            "state": state,
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
        }
    )
    return f"{base}?{params}"


def create_signed_session_token(
    secret_key: bytes,
    *,
    email: str,
    name: str,
    oid: str = "",
    ttl_seconds: int = 28800,
) -> str:
    """Create an HMAC-SHA256 signed Entra ID identity session token."""
    payload = {
        "email": str(email).strip().lower(),
        "name": str(name or email).strip(),
        "oid": str(oid or email).strip(),
        "source": "entra_id",
        "exp": int(time.time()) + max(60, int(ttl_seconds)),
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    b64 = base64.urlsafe_b64encode(raw).decode("ascii")
    sig = hmac.new(secret_key, b64.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{b64}.{sig}"


def verify_signed_session_token(secret_key: bytes, token: str) -> dict[str, Any] | None:
    """Verify an HMAC-signed Entra ID session token and return the identity dict or None."""
    if not token or "." not in token:
        return None
    b64, sig = token.rsplit(".", 1)
    expected = hmac.new(secret_key, b64.encode("ascii"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, expected):
        return None
    try:
        payload = json.loads(base64.urlsafe_b64decode(b64.encode("ascii")).decode("utf-8"))
    except Exception:
        return None
    if int(payload.get("exp") or 0) <= int(time.time()):
        return None
    email = str(payload.get("email") or "").strip().lower()
    name = str(payload.get("name") or email).strip()
    oid = str(payload.get("oid") or email).strip()
    if not email and not oid:
        return None
    return {
        "user_id": f"entra:{oid or email}",
        "email": email,
        "name": name,
        "oid": oid,
        "source": "entra_id",
        "label": "Entra ID verified",
        "four_eyes_eligible": True,
    }


def local_os_identity() -> dict[str, Any]:
    """Local fallback identity when Microsoft Entra ID SSO is not active."""
    try:
        os_user = getpass.getuser() or "local_user"
    except Exception:
        os_user = "local_user"
    return {
        "user_id": f"local:{os_user.lower()}",
        "email": "",
        "name": os_user,
        "oid": "",
        "source": "local_os",
        "label": "local, not four-eyes",
        "four_eyes_eligible": False,
    }


def resolve_request_identity(request: Any, secret_key: bytes) -> dict[str, Any]:
    """Resolve signed-in Entra ID identity from cookie/header, else fall back to OS user ('local, not four-eyes')."""
    tok = ""
    if request is not None:
        tok = (request.cookies.get(SESSION_COOKIE_NAME) or "").strip()
        if not tok:
            tok = (request.headers.get("x-flowforge-session") or "").strip()
    if tok:
        verified = verify_signed_session_token(secret_key, tok)
        if verified is not None:
            return verified
    return local_os_identity()


def compute_item_version(items: list[dict[str, Any]]) -> str:
    """Short deterministic SHA-256 fingerprint of the exact item payload version being approved."""
    canonical = json.dumps(items or [], sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
