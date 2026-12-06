"""Deterministic interleaving tests for the composition concurrency rules.

A barrier callback (``after_pin``) blocks each composition right after the
acceptance snapshot has pinned source blobs and target baseline revision,
which gives exact control over the "during composition" window without adding
any test-only hooks to the HTTP API.
"""

from __future__ import annotations

import hashlib
import os
import threading

import pytest

from conftest import pattern_bytes

from app.errors import CompositionFailed, TargetConflict
from app.store import ObjectStore


def _compose(store: ObjectStore, target: str, segments: list[dict], after_pin=None):
    from app.schemas import ComposeRequest, SegmentIn

    request = ComposeRequest(
        target=target,
        segments=[SegmentIn(**seg) for seg in segments],
    )
    return store.compose(request, after_pin=after_pin)


class Barrier:
    """Reusable entered/release synchronization pair."""

    def __init__(self, timeout: float = 20.0) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.timeout = timeout
        self.plan = None

    def callback(self, plan) -> None:
        self.plan = plan
        self.entered.set()
        if not self.release.wait(self.timeout):
            raise RuntimeError("barrier release timed out")


def _run_in_thread(fn):
    box: dict = {}

    def worker() -> None:
        try:
            box["result"] = fn()
        except BaseException as exc:  # propagate to the asserting thread
            box["error"] = exc

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    return thread, box


# ---------------------------------------------------------------------------
# 1. Source overwrite during composition -> accepted version bytes are used
# ---------------------------------------------------------------------------


def test_source_overwrite_during_compose_uses_accepted_version(store: ObjectStore):
    v1 = pattern_bytes(6 * 1024 * 1024, b"SOURCE-VERSION-ONE")
    v2 = pattern_bytes(6 * 1024 * 1024, b"SOURCE-VERSION-TWO-OVERWRITE")
    assert v1 != v2
    store.put_bytes("frag", v1)

    barrier = Barrier()
    thread, box = _run_in_thread(
        lambda: _compose(
            store,
            "image",
            [{"source": "frag", "offset": 0, "length": len(v1)}],
            after_pin=barrier.callback,
        )
    )

    assert barrier.entered.wait(10), "composition never reached the pinned phase"
    assert barrier.plan is not None
    pinned_blob = barrier.plan.segments[0].blob_path
    assert pinned_blob.read_bytes() == v1  # pinned path is the accepted blob

    # While composition is blocked after acceptance: overwrite the source.
    new_meta = store.put_bytes("frag", v2)
    assert new_meta.revision == 2
    assert store.current_version("frag").sha256 == hashlib.sha256(v2).hexdigest()

    barrier.release.set()
    thread.join(20)
    assert not thread.is_alive(), "composition thread hung"
    assert "error" not in box, f"composition failed: {box.get('error')!r}"

    result = box["result"]
    assert result.target == "image"
    assert result.revision == 1
    assert result.created is True
    assert result.segments[0].source_revision == 1  # accepted revision recorded

    # The assembled image is exactly the ACCEPTED v1 bytes, not the overwrite.
    assert store.read_object_bytes("image") == v1
    # The source's current version is the overwrite v2 and stays downloadable.
    assert store.read_object_bytes("frag") == v2
    assert store.current_version("frag").revision == 2
    # Both immutable blobs survive.
    assert pinned_blob.exists()


# ---------------------------------------------------------------------------
# 2. Target overwrite during composition -> 409 conflict, target preserved
# ---------------------------------------------------------------------------


def test_target_overwrite_during_compose_returns_conflict(store: ObjectStore):
    old_target = b"TARGET-OLD-BEFORE-COMPOSE" * 64
    concurrent_write = b"TARGET-NEW-WRITTEN-DURING-COMPOSE" * 64
    source = pattern_bytes(8 * 1024 * 1024, b"BIG-SOURCE-FOR-WINDOW")

    store.put_bytes("relimg", old_target)  # target revision 1
    store.put_bytes("frag", source)

    barrier = Barrier()
    thread, box = _run_in_thread(
        lambda: _compose(
            store,
            "relimg",
            [{"source": "frag", "offset": 0, "length": len(source)}],
            after_pin=barrier.callback,
        )
    )
    assert barrier.entered.wait(10)

    # Another request successfully writes the target while we are composing.
    meta = store.put_bytes("relimg", concurrent_write)
    assert meta.revision == 2

    barrier.release.set()
    thread.join(20)
    assert not thread.is_alive()

    error = box.get("error")
    assert isinstance(error, TargetConflict), f"expected TargetConflict, got {box!r}"
    assert error.status_code == 409
    assert error.code == "target_conflict"
    assert error.details["accepted_revision"] == 1
    assert error.details["current_revision"] == 2

    # The concurrent successful write remains the downloadable target; the
    # failed composition must not have replaced it with the staged image.
    assert store.read_object_bytes("relimg") == concurrent_write
    assert store.current_version("relimg").revision == 2
    assert list(store.staging_dir.glob("*.part")) == []


# ---------------------------------------------------------------------------
# 3. Mid-assembly failure -> the pre-existing target remains downloadable
# ---------------------------------------------------------------------------


def test_mid_composition_failure_keeps_existing_target(store: ObjectStore):
    existing_target = b"EXISTING-FIRMWARE-THAT-MUST-REMAIN-DOWNLOADABLE" * 32
    source = pattern_bytes(4 * 1024 * 1024, b"FAIL-INJECT-SOURCE")
    store.put_bytes("relimg", existing_target)  # revision 1
    store.put_bytes("frag", source)

    pinned_path: list[str] = []

    def sabotage(plan) -> None:
        pinned_path.append(str(plan.segments[0].blob_path))
        # Make the pinned immutable blob unreadable mid-composition.
        os.chmod(pinned_path[0], 0o000)

    try:
        with pytest.raises(CompositionFailed):
            _compose(
                store,
                "relimg",
                [{"source": "frag", "offset": 0, "length": len(source)}],
                after_pin=sabotage,
            )
    finally:
        if pinned_path:
            os.chmod(pinned_path[0], 0o644)

    # Existing target untouched and fully readable.
    assert store.read_object_bytes("relimg") == existing_target
    assert store.current_version("relimg").revision == 1
    assert list(store.staging_dir.glob("*.part")) == []


# ---------------------------------------------------------------------------
# 4. HTTP-level race: concurrent POST /compose and PUT target -> 409 envelope
# ---------------------------------------------------------------------------


def test_http_compose_vs_target_overwrite_returns_409(client, store, monkeypatch):
    store.put_bytes("tgt", b"old-target-bytes")
    store.put_bytes("src", pattern_bytes(2 * 1024 * 1024, b"HTTP-RACE-SRC"))

    barrier = Barrier()
    original_compose = ObjectStore.compose

    def blocked_compose(self, request, after_pin=None):  # noqa: ANN001
        return original_compose(
            self, request, after_pin=lambda plan: barrier.callback(plan)
        )

    monkeypatch.setattr(ObjectStore, "compose", blocked_compose)

    outcome: dict = {}

    def post_compose() -> None:
        outcome["response"] = client.post(
            "/compose",
            json={
                "target": "tgt",
                "segments": [{"source": "src", "offset": 0, "length": 2 * 1024 * 1024}],
            },
        )

    post_thread = threading.Thread(target=post_compose, daemon=True)
    post_thread.start()
    assert barrier.entered.wait(10)

    # Concurrent target write through the real HTTP API.
    put_response = client.put("/objects/tgt", content=b"new-target-via-http")
    assert put_response.status_code == 200
    assert put_response.json()["revision"] == 2

    barrier.release.set()
    post_thread.join(20)
    assert not post_thread.is_alive()

    response = outcome["response"]
    assert response.status_code == 409, response.text
    body = response.json()
    assert body["error"]["code"] == "target_conflict"
    assert body["error"]["details"]["accepted_revision"] == 1
    assert body["error"]["details"]["current_revision"] == 2

    # The target is the concurrent write and is downloadable.
    download = client.get("/objects/tgt")
    assert download.status_code == 200
    assert download.content == b"new-target-via-http"


# ---------------------------------------------------------------------------
# 5. Two compositions racing the same target: exactly one wins, other is 409
# ---------------------------------------------------------------------------


def test_two_concurrent_compositions_one_conflicts(store: ObjectStore):
    source = pattern_bytes(3 * 1024 * 1024, b"RACE-TWO-COMPOSES")
    store.put_bytes("frag", source)

    barriers = [Barrier(), Barrier()]
    threads: list[threading.Thread] = []
    boxes: list[dict] = []
    for i in range(2):
        box: dict = {}
        boxes.append(box)

        def run(i=i, box=box):
            try:
                box["result"] = _compose(
                    store,
                    "shared-img",
                    [{"source": "frag", "offset": 0, "length": len(source)}],
                    after_pin=barriers[i].callback,
                )
            except BaseException as exc:
                box["error"] = exc

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        threads.append(thread)

    assert barriers[0].entered.wait(10)
    assert barriers[1].entered.wait(10)
    # Both accepted against absent target (base revision 0). Release together;
    # the per-target lock serializes commits and the CAS rejects the loser.
    barriers[0].release.set()
    barriers[1].release.set()
    for thread in threads:
        thread.join(20)
        assert not thread.is_alive()

    ok_boxes = [b for b in boxes if "result" in b]
    conflict_boxes = [b for b in boxes if "error" in b]
    assert len(ok_boxes) == 1
    assert len(conflict_boxes) == 1
    assert ok_boxes[0]["result"].revision == 1
    conflict_error = conflict_boxes[0]["error"]
    assert isinstance(conflict_error, TargetConflict)
    assert conflict_error.details["current_revision"] == 1

    # Exactly one target revision exists, content correct.
    assert store.current_version("shared-img").revision == 1
    assert store.read_object_bytes("shared-img") == source
