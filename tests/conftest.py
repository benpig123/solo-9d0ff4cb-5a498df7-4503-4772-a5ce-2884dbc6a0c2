"""Pytest fixtures: every test gets an isolated on-disk store and HTTP client."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.main import app, get_store  # noqa: E402
from app.store import ObjectStore  # noqa: E402


@pytest.fixture
def store(tmp_path: Path) -> ObjectStore:
    # Small chunk size in tests so the streaming loops are exercised heavily.
    return ObjectStore(tmp_path / "store", chunk_size=64 * 1024)


@pytest.fixture
def client(store: ObjectStore) -> TestClient:
    app.dependency_overrides[get_store] = lambda: store
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


def pattern_bytes(size: int, tag: bytes, unit: int = 4096) -> bytes:
    """Deterministic non-repeating-ish fixture content with a version tag."""
    block = (tag + b"|" + bytes(range(256))).ljust(unit, b"\x5a")
    repeats = size // len(block) + 1
    return (block * repeats)[:size]


def compose_body(target: str, segments: list[dict]) -> dict:
    return {"target": target, "segments": segments}
