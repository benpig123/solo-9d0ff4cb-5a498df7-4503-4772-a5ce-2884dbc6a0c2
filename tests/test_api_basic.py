"""Upload / overwrite / download / metadata / range API tests."""

from __future__ import annotations

import hashlib

import pytest

from conftest import pattern_bytes
from app.naming import validate_name


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert body["object_count"] == 0


def test_root_lists_endpoints(client):
    r = client.get("/")
    assert r.status_code == 200
    text = r.json()["endpoints"]
    assert any("/compose" in line and "POST" in line for line in text)
    assert any("PUT  /objects/{name}" in line for line in text)


def test_invalid_names_rejected():
    # Direct validator: traversal / separators / length are all rejected.
    for bad in ["../etc", "a/b", "..", ".", "bad name", "x" * 129, "", "a\x00b", "ä"]:
        with pytest.raises(ValueError):
            validate_name(bad)


def test_invalid_routable_names_rejected_over_http(client):
    # These arrive as a single path segment but violate the charset/length
    # rules.  Dot-segment names like ".." are covered by the direct validator
    # test because HTTP clients normalize them away before sending.
    for bad in ["bad name", "bad!name", "x" * 129]:
        r = client.put(f"/objects/{bad}", content=b"x")
        assert r.status_code == 400, (bad, r.status_code, r.text)
        assert r.json()["error"]["code"] == "invalid_object_name"


def test_upload_create_overwrite_and_download(client, store):
    payload = pattern_bytes(500_000, b"FIRMWARE-V1")
    r = client.put("/objects/boot.bin", content=payload)
    assert r.status_code == 201, r.text
    meta = r.json()
    assert meta["name"] == "boot.bin"
    assert meta["revision"] == 1
    assert meta["size"] == len(payload)
    assert meta["sha256"] == hashlib.sha256(payload).hexdigest()

    r = client.get("/objects/boot.bin")
    assert r.status_code == 200
    assert r.content == payload
    assert r.headers["Content-Length"] == str(len(payload))
    assert r.headers["ETag"] == f'"{hashlib.sha256(payload).hexdigest()}"'
    assert r.headers["Accept-Ranges"] == "bytes"
    assert r.headers["X-Object-Revision"] == "1"

    r = client.head("/objects/boot.bin")
    assert r.status_code == 200
    assert r.content == b""
    assert r.headers["Content-Length"] == str(len(payload))
    assert r.headers["X-Object-Revision"] == "1"

    # Overwrite -> new revision, new bytes, old immutable blob retained.
    payload_v2 = pattern_bytes(500_000, b"FIRMWARE-V2-DIFFERENT")
    assert payload_v2 != payload
    r = client.put("/objects/boot.bin", content=payload_v2)
    assert r.status_code == 200, r.text
    assert r.json()["revision"] == 2
    assert r.json()["sha256"] == hashlib.sha256(payload_v2).hexdigest()

    r = client.get("/objects/boot.bin")
    assert r.content == payload_v2
    assert r.headers["X-Object-Revision"] == "2"

    metas = client.get("/objects").json()
    assert metas["count"] == 1
    assert metas["objects"][0]["name"] == "boot.bin"

    meta_r = client.get("/objects/boot.bin/meta")
    assert meta_r.status_code == 200
    assert meta_r.json()["revision"] == 2

    # Both content-addressed blobs must still be on disk (old version pinned-able).
    blobs = list(store.blobs_dir.iterdir())
    real_blobs = [p for p in blobs if not p.name.startswith(".")]
    assert {p.name for p in real_blobs} == {
        hashlib.sha256(payload).hexdigest(),
        hashlib.sha256(payload_v2).hexdigest(),
    }


def test_missing_object_404(client):
    assert client.get("/objects/nope").status_code == 404
    assert client.get("/objects/nope/meta").status_code == 404
    assert client.head("/objects/nope").status_code == 404
    r = client.post(
        "/compose",
        json={"target": "t", "segments": [{"source": "nope", "offset": 0, "length": 1}]},
    )
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "object_not_found"


def test_range_downloads(client):
    payload = bytes(range(256)) * 40  # 10240 bytes
    client.put("/objects/data.bin", content=payload)

    r = client.get("/objects/data.bin", headers={"Range": "bytes=100-199"})
    assert r.status_code == 206
    assert r.content == payload[100:200]
    assert r.headers["Content-Range"] == "bytes 100-199/10240"
    assert r.headers["Content-Length"] == "100"

    r = client.get("/objects/data.bin", headers={"Range": "bytes=9000-"})
    assert r.status_code == 206
    assert r.content == payload[9000:]
    assert r.headers["Content-Range"] == "bytes 9000-10239/10240"

    r = client.get("/objects/data.bin", headers={"Range": "bytes=-128"})
    assert r.status_code == 206
    assert r.content == payload[-128:]
    assert r.headers["Content-Range"] == "bytes 10112-10239/10240"

    r = client.get("/objects/data.bin", headers={"Range": "bytes=99999-"})
    assert r.status_code == 416
    assert r.json()["error"]["code"] == "range_out_of_bounds"

    r = client.get("/objects/data.bin", headers={"Range": "items=0-10"})
    assert r.status_code == 416


def test_compose_validation_422(client):
    r = client.post("/compose", json={"target": "img", "segments": []})
    assert r.status_code == 422

    r = client.post(
        "/compose",
        json={"target": "img", "segments": [{"source": "a", "offset": -1, "length": 1}]},
    )
    assert r.status_code == 422

    r = client.post(
        "/compose",
        json={"target": "img", "segments": [{"source": "a/b", "offset": 0, "length": 1}]},
    )
    assert r.status_code == 422
