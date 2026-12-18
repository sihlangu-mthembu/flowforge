"""Shared test helpers — adds 'testserver' to ALLOWED_LOCAL_HOSTS strictly inside the test fixture."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

from fastapi.testclient import TestClient

import server


@contextmanager
def local_test_client(app=None) -> Iterator[TestClient]:
    """TestClient fixture that temporarily permits Starlette's 'testserver' Host header."""
    target_app = app or server.app
    added = "testserver" not in server.ALLOWED_LOCAL_HOSTS
    if added:
        server.ALLOWED_LOCAL_HOSTS.add("testserver")
    try:
        with TestClient(target_app) as client:
            yield client
    finally:
        if added:
            server.ALLOWED_LOCAL_HOSTS.discard("testserver")
