#!/usr/bin/env python3
"""End-to-end API demonstration for the GSB firmware object library.

Pure Python standard library — no third-party packages needed on the client.
Works against a locally launched uvicorn or the `api` service started by
Docker Compose.

The script exercises, with real byte transfers:
  1. health / list / upload (create + overwrite) / metadata / download;
  2. ordered ranged composition and checksum verification;
  3. an out-of-range / missing-source error path;
  4. OVERWRITE SOURCE DURING COMPOSITION  -> assembled bytes are the
     accepted (v1) versions while the source now serves v2;
  5. OVERWRITE TARGET DURING COMPOSITION  -> 409 target_conflict and the
     concurrent target write stays downloadable.

Usage:
  python3 scripts/demo.py [--base-url http://127.0.0.1:8000]
                          [--work /tmp/gsb-demo] [--big-mb 128]
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import sys
import threading
import time
import urllib.parse
from pathlib import Path


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            block = f.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def write_fixture(path: Path, size: int, tag: str) -> None:
    """Write a deterministic, version-tagged fixture file of exactly *size*."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tag_line = f"# fixture {tag}\n".encode()
    cycle = bytes(range(256))
    with open(path, "wb") as f:
        f.write(tag_line)
        written = len(tag_line)
        while written < size:
            n = min(1 << 20, size - written)
            f.write((cycle * (n // 256 + 1))[:n])
            written += n


def concat_ranges_checksum(parts: list[tuple[Path, int, int]]) -> tuple[str, int]:
    """Checksum and total size of concatenated (file, offset, length) ranges."""
    h = hashlib.sha256()
    total = 0
    for path, offset, length in parts:
        with open(path, "rb") as f:
            f.seek(offset)
            remaining = length
            while remaining > 0:
                block = f.read(min(1 << 20, remaining))
                if not block:
                    raise RuntimeError(f"short read while hashing {path}")
                h.update(block)
                total += len(block)
                remaining -= len(block)
    return h.hexdigest(), total


class ApiClient:
    def __init__(self, base_url: str) -> None:
        parsed = urllib.parse.urlparse(base_url)
        if parsed.scheme != "http":
            raise SystemExit(f"only http:// base URLs are supported, got {base_url!r}")
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or 8000
        self.prefix = parsed.path.rstrip("/")

    def _conn(self) -> http.client.HTTPConnection:
        return http.client.HTTPConnection(self.host, self.port, timeout=600)

    def wait_health(self, attempts: int = 60, delay: float = 1.0) -> dict:
        last_error: Exception | None = None
        for _ in range(attempts):
            try:
                conn = self._conn()
                conn.request("GET", self.prefix + "/health")
                resp = conn.getresponse()
                data = resp.read()
                if resp.status == 200:
                    return json.loads(data)
                last_error = RuntimeError(f"health status {resp.status}: {data[:200]!r}")
            except OSError as exc:
                last_error = exc
            time.sleep(delay)
        raise SystemExit(f"server never became healthy: {last_error}")

    def _path(self, name: str, suffix: str = "") -> str:
        return self.prefix + "/objects/" + urllib.parse.quote(name, safe=".-_") + suffix

    def put_bytes(self, name: str, payload: bytes) -> tuple[int, dict]:
        conn = self._conn()
        conn.request(
            "PUT",
            self._path(name),
            body=payload,
            headers={"Content-Type": "application/octet-stream", "Content-Length": str(len(payload))},
        )
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, json.loads(raw or b"{}")

    def put_file(self, name: str, path: Path) -> tuple[int, dict, float]:
        size = path.stat().st_size
        started = time.time()
        conn = self._conn()
        conn.putrequest("PUT", self._path(name))
        conn.putheader("Content-Type", "application/octet-stream")
        conn.putheader("Content-Length", str(size))
        conn.endheaders()
        with open(path, "rb") as f:
            while True:
                block = f.read(1 << 20)
                if not block:
                    break
                conn.send(block)
        resp = conn.getresponse()
        raw = resp.read()
        elapsed = time.time() - started
        return resp.status, json.loads(raw or b"{}"), elapsed

    def get_json(self, path: str) -> tuple[int, dict]:
        conn = self._conn()
        conn.request("GET", self.prefix + path)
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, json.loads(raw or b"{}")

    def post_compose(self, spec: dict) -> tuple[int, dict, float]:
        body = json.dumps(spec).encode()
        started = time.time()
        conn = self._conn()
        conn.request(
            "POST",
            self.prefix + "/compose",
            body=body,
            headers={"Content-Type": "application/json", "Content-Length": str(len(body))},
        )
        resp = conn.getresponse()
        raw = resp.read()
        elapsed = time.time() - started
        return resp.status, json.loads(raw or b"{}"), elapsed

    def download(self, name: str, dest: Path) -> tuple[int, int, str]:
        """Stream a download to *dest*, returning (status, size, sha256)."""
        dest.parent.mkdir(parents=True, exist_ok=True)
        conn = self._conn()
        conn.request("GET", self._path(name))
        resp = conn.getresponse()
        if resp.status != 200:
            body = resp.read()[:500]
            raise RuntimeError(f"download {name} failed: {resp.status} {body!r}")
        h = hashlib.sha256()
        size = 0
        with open(dest, "wb") as out:
            while True:
                block = resp.read(1 << 20)
                if not block:
                    break
                out.write(block)
                h.update(block)
                size += len(block)
        return resp.status, size, h.hexdigest()


class Checks:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0

    def expect(self, condition: bool, label: str, detail: str = "") -> None:
        if condition:
            self.passed += 1
            print(f"  PASS  {label}")
        else:
            self.failed += 1
            print(f"  FAIL  {label}  {detail}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--work", default="/tmp/gsb-demo")
    parser.add_argument("--big-mb", type=int, default=128, help="size of the kernel fixture in MiB")
    args = parser.parse_args()

    work = Path(args.work)
    fix = work / "fixtures"
    out_dir = work / "downloads"
    fix.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    checks = Checks()
    cli = ApiClient(args.base_url)

    print("=" * 78)
    print("GSB firmware object library — API demonstration")
    print(f"base URL : {args.base_url}")
    print(f"work dir : {work}")
    print("=" * 78)

    health = cli.wait_health()
    log(f"health OK: {health}")
    checks.expect(health.get("status") == "ok", "GET /health returns ok")

    # ------------------------------------------------------------- fixtures
    boot_size = 2 * 1024 * 1024
    kernel_size = args.big_mb * 1024 * 1024
    rootfs_size = max(16, args.big_mb // 4) * 1024 * 1024

    boot = fix / "boot.bin"
    kernel_v1 = fix / "kernel-v1.bin"
    rootfs = fix / "rootfs.bin"
    kernel_v2 = fix / "kernel-v2-overwrite.bin"
    target_old = fix / "target-old.txt"
    target_new = fix / "target-new.txt"

    log(f"generating fixtures: boot={boot_size//1024//1024}MiB, "
        f"kernel={kernel_size//1024//1024}MiB (v1+v2), rootfs={rootfs_size//1024//1024}MiB")
    write_fixture(boot, boot_size, "BOOTLOADER-V1")
    write_fixture(kernel_v1, kernel_size, "KERNEL-V1-ACCEPTED")
    write_fixture(rootfs, rootfs_size, "ROOTFS-V1")
    write_fixture(kernel_v2, kernel_size, "KERNEL-V2-OVERWRITE")
    target_old.write_bytes(b"TARGET-OLD-CONTENT\n")
    target_new.write_bytes(b"TARGET-NEW-CONTENT-WRITTEN-DURING-COMPOSE\n")

    boot_sha = sha256_file(boot)
    kernel_v1_sha = sha256_file(kernel_v1)
    rootfs_sha = sha256_file(rootfs)
    kernel_v2_sha = sha256_file(kernel_v2)
    log(f"fixture sha256 kernel-v1={kernel_v1_sha[:16]}… kernel-v2={kernel_v2_sha[:16]}…")

    # ------------------------------------------------------------- uploads
    print("\n-- 1. upload / overwrite / list / metadata ---------------------------")
    for name, path in [("bootloader", boot), ("kernel", kernel_v1), ("rootfs", rootfs)]:
        status, meta, elapsed = cli.put_file(name, path)
        log(f"PUT /objects/{name} -> {status} rev={meta.get('revision')} "
            f"size={meta.get('size')} in {elapsed:.2f}s "
            f"({path.stat().st_size / 1e6 / max(elapsed, 1e-9):.0f} MB/s client-side)")
        checks.expect(status in (200, 201) and meta["sha256"] == sha256_file(path),
                      f"upload {name} checksum matches")

    status, listing = cli.get_json("/objects")
    names = [o["name"] for o in listing.get("objects", [])]
    log(f"GET /objects -> {status}, count={listing.get('count')}, names={names}")
    checks.expect(status == 200 and set(["bootloader", "kernel", "rootfs"]).issubset(set(names)),
                  "list contains uploaded fragments")

    status, meta = cli.get_json("/objects/kernel/meta")
    checks.expect(status == 200 and meta["revision"] == 1 and meta["sha256"] == kernel_v1_sha,
                  "kernel metadata shows revision 1 and v1 checksum")

    # --------------------------------------------------- normal composition
    print("\n-- 2. ordered ranged composition + streaming download ----------------")
    kernel_part_len = kernel_size // 2  # use the first half of kernel
    release_segments = [
        {"source": "bootloader", "offset": 0, "length": boot_size},
        {"source": "kernel", "offset": 0, "length": kernel_part_len},
        {"source": "rootfs", "offset": 0, "length": rootfs_size},
    ]
    expected_sha, expected_size = concat_ranges_checksum(
        [
            (boot, 0, boot_size),
            (kernel_v1, 0, kernel_part_len),
            (rootfs, 0, rootfs_size),
        ]
    )
    spec = {"target": "firmware-release-1.0", "segments": release_segments}
    status, body, elapsed = cli.post_compose(spec)
    log(f"POST /compose firmware-release-1.0 -> {status} rev={body.get('revision')} "
        f"size={body.get('size')} in {elapsed:.2f}s")
    checks.expect(status == 200, "release compose succeeds", json.dumps(body)[:300])
    checks.expect(body.get("size") == expected_size, "composed size equals sum of ranges",
                  f"got {body.get('size')} expected {expected_size}")
    checks.expect(body.get("sha256") == expected_sha, "composed sha256 equals ordered concat")

    img_path = out_dir / "firmware-release-1.0.img"
    dl_status, dl_size, dl_sha = cli.download("firmware-release-1.0", img_path)
    log(f"GET /objects/firmware-release-1.0 -> {dl_status} {dl_size} bytes sha={dl_sha[:16]}…")
    checks.expect(dl_status == 200 and dl_sha == expected_sha,
                  "downloaded image byte-for-byte matches expected concatenation")

    # -------------------------------------------------------- error paths
    print("\n-- 3. validation / failure envelopes ---------------------------------")
    status, body, _elapsed = cli.post_compose({
        "target": "should-not-exist",
        "segments": [{"source": "kernel", "offset": 0, "length": kernel_size + 1}],
    })
    log(f"out-of-range compose -> {status} code={body.get('error', {}).get('code')}")
    checks.expect(status == 416 and body["error"]["code"] == "range_out_of_bounds",
                  "range beyond source size -> 416 range_out_of_bounds")
    status, _ = cli.get_json("/objects/should-not-exist/meta")
    checks.expect(status == 404, "failed compose did not create its target")

    status, body, _elapsed = cli.post_compose({
        "target": "should-not-exist-2",
        "segments": [{"source": "missing-fragment", "offset": 0, "length": 16}],
    })
    checks.expect(status == 404 and body["error"]["code"] == "object_not_found",
                  "missing source -> 404 object_not_found")

    # ------------------------------------------- RACE 1: overwrite source
    print("\n-- 4. RACE: overwrite SOURCE while composition is in flight ---------")
    pinned_segments = [
        {"source": "kernel", "offset": 0, "length": kernel_size},
        {"source": "rootfs", "offset": 0, "length": rootfs_size},
    ]
    pinned_expected_sha, pinned_expected_size = concat_ranges_checksum(
        [(kernel_v1, 0, kernel_size), (rootfs, 0, rootfs_size)]
    )
    race_box: dict = {}

    def race1_worker() -> None:
        t0 = time.time()
        status, body, elapsed = cli.post_compose(
            {"target": "firmware-pinned", "segments": pinned_segments}
        )
        race_box["status"] = status
        race_box["body"] = body
        race_box["compose_elapsed"] = elapsed
        race_box["compose_wall"] = time.time() - t0

    race_thread = threading.Thread(target=race1_worker, daemon=True)
    t_compose_start = time.time()
    race_thread.start()
    time.sleep(0.2)  # let acceptance pin the v1 source versions

    t_up_start = time.time()
    up_status, up_meta, up_elapsed = cli.put_file("kernel", kernel_v2)
    t_up_end = time.time()
    log(f"concurrent overwrite PUT kernel <- kernel-v2 -> {up_status} rev={up_meta.get('revision')} "
        f"upload {up_elapsed:.2f}s")
    race_thread.join(timeout=300)
    t_compose_end = time.time()
    checks.expect(not race_thread.is_alive(), "race-1 compose finished")

    r1_status = race_box.get("status")
    r1_body = race_box.get("body", {})
    log(f"race-1 compose -> {r1_status} rev={r1_body.get('revision')} "
        f"elapsed={race_box.get('compose_elapsed'):.2f}s; "
        f"upload window [{t_up_start - t_compose_start:+.2f}s, {t_up_end - t_compose_start:+.2f}s] "
        f"compose ended at +{t_compose_end - t_compose_start:.2f}s")
    checks.expect(r1_status == 200, "race-1 compose succeeds despite source overwrite",
                  json.dumps(r1_body)[:300])
    checks.expect(r1_body.get("sha256") == pinned_expected_sha,
                  "composed image uses the ACCEPTED kernel-v1 + rootfs-v1 bytes")
    checks.expect(
        all(s["source_revision"] == 1 for s in r1_body.get("segments", []) if s["source"] == "kernel"),
        "response records the pinned source revision 1 for kernel",
    )

    pinned_img = out_dir / "firmware-pinned.img"
    _, _, pinned_dl_sha = cli.download("firmware-pinned", pinned_img)
    checks.expect(pinned_dl_sha == pinned_expected_sha,
                  "downloaded race-1 image checksum == accepted v1 concatenation")

    status, kernel_meta_now = cli.get_json("/objects/kernel/meta")
    log(f"kernel current meta after overwrite: rev={kernel_meta_now.get('revision')} "
        f"sha={kernel_meta_now.get('sha256', '')[:16]}… (v2 sha {kernel_v2_sha[:16]}…)")
    checks.expect(status == 200 and kernel_meta_now.get("revision") == 2
                  and kernel_meta_now.get("sha256") == kernel_v2_sha,
                  "source object now serves the overwritten v2 version")

    # ------------------------------------------- RACE 2: overwrite target
    print("\n-- 5. RACE: overwrite TARGET while composition is in flight -----------")
    status, meta_old = cli.put_bytes("firmware-conflict", target_old.read_bytes())
    checks.expect(status == 201 and meta_old.get("revision") == 1,
                   "pre-create conflict target at revision 1")

    conflict_box: dict = {}

    def race2_worker() -> None:
        status, body, elapsed = cli.post_compose(
            {"target": "firmware-conflict", "segments": pinned_segments}
        )
        conflict_box["status"] = status
        conflict_box["body"] = body
        conflict_box["elapsed"] = elapsed

    race2_thread = threading.Thread(target=race2_worker, daemon=True)
    t2_start = time.time()
    race2_thread.start()
    time.sleep(0.2)
    t_put_start = time.time()
    put_status, put_meta = cli.put_bytes("firmware-conflict", target_new.read_bytes())
    t_put_end = time.time()
    log(f"concurrent target overwrite PUT firmware-conflict -> {put_status} "
        f"rev={put_meta.get('revision')} (tiny write, "
        f"window +{t_put_start - t2_start:.2f}s..+{t_put_end - t2_start:.2f}s)")
    race2_thread.join(timeout=300)
    checks.expect(not race2_thread.is_alive(), "race-2 compose finished")

    c_status = conflict_box.get("status")
    c_body = conflict_box.get("body", {})
    log(f"race-2 compose -> {c_status} error={c_body.get('error', {}).get('code')} "
        f"details={c_body.get('error', {}).get('details')} elapsed={conflict_box.get('elapsed'):.2f}s")
    checks.expect(c_status == 409, "concurrent target write makes compose return 409")
    checks.expect(c_body.get("error", {}).get("code") == "target_conflict",
                  "409 body uses code target_conflict")
    checks.expect(c_body.get("error", {}).get("details", {}).get("current_revision") == 2,
                  "conflict details report accepted=1/current=2")

    conflict_dl = out_dir / "firmware-conflict-download.bin"
    cdl_status, cdl_size, cdl_sha = cli.download("firmware-conflict", conflict_dl)
    new_sha = hashlib.sha256(target_new.read_bytes()).hexdigest()
    checks.expect(cdl_status == 200 and cdl_sha == new_sha,
                  "failed composition leaves the concurrent target write downloadable")
    status, conflict_meta = cli.get_json("/objects/firmware-conflict/meta")
    checks.expect(status == 200 and conflict_meta.get("revision") == 2,
                  "conflict target remains at revision 2 (composition did not replace it)")

    # ------------------------------------------------------------- summary
    print("\n" + "=" * 78)
    print(f"DEMO SUMMARY: {checks.passed} passed, {checks.failed} failed")
    print(f"artifacts under: {work}")
    print("=" * 78)
    return 1 if checks.failed else 0


if __name__ == "__main__":
    sys.exit(main())
