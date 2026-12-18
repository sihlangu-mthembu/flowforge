"""E14: Shared per-credential rate limiter (requests/sec + requests/day), queuing calls instead of failing."""

from __future__ import annotations

import asyncio
import time
from typing import Any

_CRED_LOCKS: dict[str, asyncio.Lock] = {}


def _get_lock(cred_id: str) -> asyncio.Lock:
    lock = _CRED_LOCKS.get(cred_id)
    if lock is None:
        lock = asyncio.Lock()
        _CRED_LOCKS[cred_id] = lock
    return lock


async def acquire_credential_slot(
    store: Any,
    cred_id: str,
    *,
    rps: float = 0.0,
    rpd: int = 0,
    max_wait_s: float = 15.0,
) -> float:
    """Wait until a rate-limit slot is available for `cred_id`, then record the hit. Returns seconds waited."""
    if store is None or (rps <= 0 and rpd <= 0):
        return 0.0
    t_start = time.monotonic()
    waited = 0.0
    lock = _get_lock(cred_id)
    async with lock:
        while True:
            now = time.time()
            # Daily quota check
            if rpd > 0:
                day_cnt, _ = store.count_rate_limit_hits(cred_id, now - 86400.0)
                if day_cnt >= rpd:
                    raise RuntimeError(f"Credential '{cred_id}' daily rate limit reached ({day_cnt}/{rpd} requests/day).")

            # Per-second sliding window check (queues instead of failing!)
            if rps > 0:
                max_in_sec = max(1, int(rps)) if rps >= 1.0 else 1
                window = 1.0 if rps >= 1.0 else (1.0 / rps)
                cnt, oldest = store.count_rate_limit_hits(cred_id, now - window)
                if cnt >= max_in_sec and oldest is not None:
                    sleep_for = max(0.01, (oldest + window) - now + 0.005)
                    if (time.monotonic() - t_start) + sleep_for > max_wait_s:
                        raise TimeoutError(f"Credential '{cred_id}' rate-limit queue exceeded {max_wait_s}s wait")
                    await asyncio.sleep(sleep_for)
                    waited += sleep_for
                    continue

            store.record_rate_limit_hit(cred_id, time.time())
            return round(waited, 4)
