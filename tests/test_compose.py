"""Correctness tests for ordered, ranged image composition."""

from __future__ import annotations

import hashlib

from conftest import pattern_bytes

from app.schemas import ComposeRequest, SegmentIn


def make_request(target: str, segments: list[dict]) -> ComposeRequest:
    return ComposeRequest(
        target=target,
        segments=[SegmentIn(**seg) for seg in segments],
    )


def expected_concat(parts: list[tuple[bytes, int, int]]) -> bytes:
    """Concatenate (data, offset, length) ranges the way compose should."""
    out = b""
    for data, offset, length in parts:
        out += data[offset : offset + length]
    return out


def test_compose_assembles_ranges_in_order_via_http(client, store):
    boot = pattern_bytes(2 * 1024 * 1024, b"BOOTLOADER")
    kernel = pattern_bytes(8 * 1024 * 1024, b"KERNEL-V1")
    rootfs = pattern_bytes(4 * 1024 * 1024, b"ROOTFS-V1")
    store.put_bytes("boot", boot)
    store.put_bytes("kernel", kernel)
    store.put_bytes("rootfs", rootfs)

    segments = [
        {"source": "boot", "offset": 0, "length": len(boot)},
        {"source": "kernel", "offset": 1024, "length": 3 * 1024 * 1024},
        {"source": "rootfs", "offset": 512, "length": 2 * 1024 * 1024},
    ]
    expected = expected_concat(
        [
            (boot, 0, len(boot)),
            (kernel, 1024, 3 * 1024 * 1024),
            (rootfs, 512, 2 * 1024 * 1024),
        ]
    )

    r = client.post("/compose", json={"target": "firmware.bin", "segments": segments})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["target"] == "firmware.bin"
    assert body["revision"] == 1
    assert body["created"] is True
    assert body["size"] == len(expected)
    assert body["sha256"] == hashlib.sha256(expected).hexdigest()
    assert [s["source"] for s in body["segments"]] == ["boot", "kernel", "rootfs"]
    # Pinned revisions recorded at acceptance.
    assert [s["source_revision"] for s in body["segments"]] == [1, 1, 1]

    # Download the assembled image through the API and compare byte-for-byte.
    dl = client.get("/objects/firmware.bin")
    assert dl.status_code == 200
    assert dl.content == expected
    assert dl.headers["X-Object-Revision"] == "1"


def test_compose_increments_target_revision_and_keeps_history(client, store):
    store.put_bytes("src", pattern_bytes(100_000, b"SRC"))
    spec = {"target": "img", "segments": [{"source": "src", "offset": 0, "length": 100_000}]}

    r1 = client.post("/compose", json=spec)
    assert r1.status_code == 200
    assert r1.json()["revision"] == 1 and r1.json()["created"] is True

    # A plain upload over the target bumps its revision.
    r = client.put("/objects/img", content=b"manual-overwrite")
    assert r.status_code == 200 and r.json()["revision"] == 2

    # Another compose bases on revision 2 and commits revision 3.
    r2 = client.post("/compose", json=spec)
    assert r2.status_code == 200, r2.text
    assert r2.json()["revision"] == 3 and r2.json()["created"] is False
    assert client.get("/objects/img").content == pattern_bytes(100_000, b"SRC")


def test_compose_range_beyond_size_416_and_target_untouched(client, store):
    store.put_bytes("src", b"0123456789")
    store.put_bytes("target", b"existing-image")

    r = client.post(
        "/compose",
        json={
            "target": "target",
            "segments": [{"source": "src", "offset": 5, "length": 100}],
        },
    )
    assert r.status_code == 416
    assert r.json()["error"]["code"] == "range_out_of_bounds"
    assert r.json()["error"]["details"]["size"] == 10

    # Existing target is still the old bytes and still downloadable.
    assert client.get("/objects/target").content == b"existing-image"
    assert store.current_version("target").revision == 1
    # No staging leftovers.
    assert list(store.staging_dir.glob("*.part")) == []


def test_compose_missing_source_404(client):
    r = client.post(
        "/compose",
        json={
            "target": "t",
            "segments": [{"source": "ghost", "offset": 0, "length": 10}],
        },
    )
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "object_not_found"


def test_compose_same_source_twice_and_target_equals_source(store):
    payload = pattern_bytes(200_000, b"SELF")
    store.put_bytes("same", payload)
    req = make_request(
        "same",  # target name == source name
        [
            {"source": "same", "offset": 0, "length": 100_000},
            {"source": "same", "offset": 100_000, "length": 100_000},
        ],
    )
    result = store.compose(req)
    assert result.revision == 2  # source was rev 1; compose commits rev 2
    assert result.size == len(payload)
    assert store.read_object_bytes("same") == payload
    assert store.current_version("same").revision == 2
