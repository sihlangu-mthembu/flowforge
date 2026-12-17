"""Binary attachment storage under data/binary/<execution_id>/ (E7)."""

from __future__ import annotations

import mimetypes
import re
import shutil
import uuid
from pathlib import Path
from typing import Any

BINARY_DIR = Path(__file__).resolve().parent.parent / "data" / "binary"
_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _sanitize_filename(name: str) -> str:
    base = Path(name or "file.bin").name
    cleaned = _SAFE_NAME_RE.sub("_", base).strip("._")
    return cleaned or "file.bin"


def save_binary(
    execution_id: str,
    content: bytes,
    file_name: str,
    mime_type: str | None = None,
    *,
    base_dir: Path | None = None,
) -> dict[str, Any]:
    """Persist binary bytes to disk under data/binary/<execution_id>/ and return metadata ref."""
    root = Path(base_dir) if base_dir is not None else BINARY_DIR
    safe_ex = _sanitize_filename(execution_id or "adhoc")
    safe_fn = _sanitize_filename(file_name)
    unique_fn = f"{uuid.uuid4().hex[:8]}_{safe_fn}"
    ex_dir = root / safe_ex
    ex_dir.mkdir(parents=True, exist_ok=True)
    target = ex_dir / unique_fn
    target.write_bytes(content)

    guessed_mime = mime_type or mimetypes.guess_type(safe_fn)[0] or "application/octet-stream"
    ref = f"{safe_ex}/{unique_fn}"
    return {
        "file_name": safe_fn,
        "mime_type": guessed_mime,
        "size": len(content),
        "ref": ref,
        "url": f"/api/binary/{ref}",
    }


def resolve_binary_ref(ref: str, *, base_dir: Path | None = None) -> Path:
    """Resolve a binary ref safely inside BINARY_DIR (blocks path traversal)."""
    root = (Path(base_dir) if base_dir is not None else BINARY_DIR).resolve()
    rel = Path(str(ref or "").lstrip("/\\"))
    candidate = (root / rel).resolve()
    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"Invalid binary reference outside storage root: {ref}") from exc
    if not candidate.exists() or not candidate.is_file():
        raise FileNotFoundError(f"Binary attachment not found: {ref}")
    return candidate


def cleanup_execution_binaries(execution_ids: list[str], *, base_dir: Path | None = None) -> int:
    """Remove data/binary/<execution_id>/ directories when executions are pruned."""
    root = (Path(base_dir) if base_dir is not None else BINARY_DIR).resolve()
    removed = 0
    for ex_id in execution_ids:
        safe_ex = _sanitize_filename(ex_id)
        target = (root / safe_ex).resolve()
        try:
            target.relative_to(root)
        except ValueError:
            continue
        if target.exists() and target.is_dir():
            shutil.rmtree(target, ignore_errors=True)
            removed += 1
    return removed
