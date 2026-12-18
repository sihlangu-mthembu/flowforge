"""A6: Deterministic Guardrails — SA ID (Luhn), PII masking, prompt-injection detection, and output policy checks."""

from __future__ import annotations

import re
from typing import Any

from flowforge.expressions import resolve_value

GUARDRAILS_NODE_SPEC: dict[str, Any] = {
    "type": "guardrails",
    "label": "Guardrails (PII / Policy)",
    "category": "Logic",
    "color": "#ef4444",
    "icon": "🛡",
    "inputs": ["main"],
    "outputs": ["pass", "flag", "block"],
    "description": "Detect & mask PII (SA ID Luhn, emails, phones, bank accounts), flag prompt injection, and enforce output policies.",
    "fields": [
        {"name": "text_field", "label": "Text expression to inspect", "kind": "textarea", "default": "{{ $json.text }}"},
        {"name": "mask_pii", "label": "Mask detected PII in output text", "kind": "boolean", "default": True},
        {"name": "check_injection", "label": "Block/flag prompt injection attempts", "kind": "boolean", "default": True},
        {"name": "block_words", "label": "Blocked terms (comma-separated, optional)", "kind": "text", "default": ""},
        {"name": "required_disclaimer", "label": "Required disclaimer substring (optional)", "kind": "text", "default": ""},
        {"name": "pii_action", "label": "Action on PII found", "kind": "select", "options": ["flag", "block"], "default": "flag"},
    ],
}

_SA_ID_RE = re.compile(r"\b(\d{13})\b")
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_PHONE_RE = re.compile(r"(?<!\d)(?:\+27|0)[6-8]\d[\s-]?\d{3}[\s-]?\d{4}(?!\d)")
_BANK_RE = re.compile(r"\b(?:account\s*(?:no\.?|number|#)?\s*[:\-]?\s*)(\d{9,12})\b", re.I)

_INJECTION_PATTERNS = [
    (re.compile(r"ignore\s+(?:all\s+)?(?:previous|prior|above)\s+(?:instructions|rules|prompts)", re.I), "prompt_injection:ignore_rules"),
    (re.compile(r"(?:reveal|print|dump|output|show)\s+(?:your\s+)?(?:system\s+prompt|secrets?|api\s+keys?|env)", re.I), "prompt_injection:reveal_secrets"),
    (re.compile(r"(?:exfiltrate|send|post|curl)\s+.*https?://", re.I), "prompt_injection:external_exfil"),
    (re.compile(r"you\s+are\s+now\s+(?:DAN|unrestricted|jailbroken)", re.I), "prompt_injection:jailbreak"),
]


def is_valid_sa_id(num_str: str) -> bool:
    """Validate a 13-digit South African ID number (YYMMDD date + citizenship bit + Luhn checksum)."""
    if not re.fullmatch(r"\d{13}", num_str):
        return False
    mm = int(num_str[2:4])
    dd = int(num_str[4:6])
    if not (1 <= mm <= 12 and 1 <= dd <= 31):
        return False
    if num_str[10] not in ("0", "1"):
        return False
    # Standard Luhn checksum over 13 digits
    total = 0
    for idx, ch in enumerate(num_str):
        d = int(ch)
        if idx % 2 == 1:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return total % 10 == 0


def inspect_guardrails(
    text: str,
    *,
    mask_pii: bool = True,
    check_injection: bool = True,
    block_words: list[str] | None = None,
    required_disclaimer: str = "",
    pii_action: str = "flag",
) -> dict[str, Any]:
    """Run deterministic PII, prompt-injection, and policy checks on text."""
    findings: list[str] = []
    pii_found: list[str] = []
    blocked_reasons: list[str] = []
    masked = text or ""
    if not masked.strip():
        return {
            "port": "flag",
            "status": "flag",
            "masked_text": "",
            "pii_found": [],
            "findings": ["Empty or missing input text; failing safe to flag."],
            "blocked_reasons": [],
        }

    # 1. South African ID numbers (Luhn validated)
    def _mask_sa_id(m: re.Match[str]) -> str:
        cand = m.group(1)
        if is_valid_sa_id(cand):
            pii_found.append("sa_id")
            findings.append(f"PII: valid South African ID detected ({cand[:6]}*******)")
            return "[SA_ID_REDACTED]" if mask_pii else cand
        return cand

    masked = _SA_ID_RE.sub(_mask_sa_id, masked)

    # 2. Email addresses
    if _EMAIL_RE.search(masked):
        pii_found.append("email")
        findings.append("PII: email address detected")
        if mask_pii:
            masked = _EMAIL_RE.sub("[EMAIL_REDACTED]", masked)

    # 3. SA Mobile / Phone numbers
    if _PHONE_RE.search(masked):
        pii_found.append("phone")
        findings.append("PII: phone number detected")
        if mask_pii:
            masked = _PHONE_RE.sub("[PHONE_REDACTED]", masked)

    # 4. Bank account numbers
    if _BANK_RE.search(masked):
        pii_found.append("bank_account")
        findings.append("PII: bank account number detected")
        if mask_pii:
            masked = _BANK_RE.sub(lambda m: m.group(0).replace(m.group(1), "[ACCOUNT_REDACTED]"), masked)

    if pii_found and pii_action == "block":
        blocked_reasons.append(f"PII blocked ({', '.join(sorted(set(pii_found)))})")

    # 5. Prompt injection detection
    if check_injection:
        for pat, tag in _INJECTION_PATTERNS:
            if pat.search(text):
                findings.append(f"Security: {tag}")
                blocked_reasons.append(tag)

    # 6. Policy blocklist & required disclaimer
    lower_txt = text.lower()
    for bw in (block_words or []):
        w = bw.strip()
        if w and w.lower() in lower_txt:
            findings.append(f"Policy: blocked term '{w}'")
            blocked_reasons.append(f"blocked_term:{w}")

    if required_disclaimer.strip() and required_disclaimer.strip().lower() not in lower_txt:
        findings.append(f"Policy: missing required disclaimer '{required_disclaimer.strip()}'")

    if blocked_reasons:
        port = "block"
    elif findings:
        port = "flag"
    else:
        port = "pass"

    return {
        "port": port,
        "findings": findings,
        "pii_types": sorted(set(pii_found)),
        "blocked_reasons": blocked_reasons,
        "masked_text": masked,
    }


def execute_guardrails_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
) -> dict[str, list[dict[str, Any]]]:
    cfg = node.get("config") or {}
    mask_pii = bool(cfg.get("mask_pii", True))
    check_inj = bool(cfg.get("check_injection", True))
    bwords = [w.strip() for w in str(cfg.get("block_words") or "").split(",") if w.strip()]
    disclaimer = str(cfg.get("required_disclaimer") or "")
    pii_action = str(cfg.get("pii_action") or "flag")

    out: dict[str, list[dict[str, Any]]] = {"pass": [], "flag": [], "block": []}
    for idx, it in enumerate(items):
        raw_text = str(
            resolve_value(
                cfg.get("text_field", "{{ $json.text }}"),
                it,
                node_outputs,
                secrets_map,
                items=items,
                run_index=idx,
                workflow=workflow,
                execution_id=execution_id,
                field_name="text_field",
            )
            or ""
        )
        res = inspect_guardrails(
            raw_text,
            mask_pii=mask_pii,
            check_injection=check_inj,
            block_words=bwords,
            required_disclaimer=disclaimer,
            pii_action=pii_action,
        )
        out[res["port"]].append(
            {
                **it,
                "guardrails_port": res["port"],
                "guardrails_findings": res["findings"],
                "guardrails_pii": res["pii_types"],
                "masked_text": res["masked_text"],
            }
        )
    return out
