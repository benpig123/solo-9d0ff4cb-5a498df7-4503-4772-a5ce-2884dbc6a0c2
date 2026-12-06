#!/usr/bin/env python3
"""Measure the uvicorn server process RSS during large upload/download/compose.

The streaming design must keep server memory roughly flat regardless of object
size.  This probe drives a large object through the real HTTP API while
sampling ``/proc/<pid>/status:VmRSS`` of the server process.

Stdlib only.  The server PID is auto-discovered from ``/proc`` (a process
whose cmdline contains ``uvicorn`` and ``app.main:app``) or passed with
``--pid``.  Run the server on the same host (not inside a separate container
PID namespace) for automatic discovery.

Usage:
  python3 scripts/memory_probe.py [--base-url http://127.0.0.1:8000]
                                  [--pid 1234] [--size-mb 512] [--work /tmp/gsb-mem]
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import threading
import time
import urllib.parse
from pathlib import Path


def find_server_pid() -> int | None:
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            cmdline = (proc / "cmdline").read_bytes().replace(b"\0", b" ").decode("utf-8", "replace")
        except OSError:
            continue
        if "uvicorn" in cmdline and "app.main:app" in cmdline:
            return int(proc.name)
    return None


def read_rss_mib(pid: int) -> float | None:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024.0  # kB -> MiB
    except OSError:
        return None
    return None


class RssSampler(threading.Thread):
    def __init__(self, pid: int, interval: float = 0.02) -> None:
        super().__init__(daemon=True)
        self.pid = pid
        self.interval = interval
        self.samples: list[tuple[float, float]] = []
        self._stop_event = threading.Event()

    def run(self) -> None:
        start = time.time()
        while not self._stop_event.is_set():
            rss = read_rss_mib(self.pid)
            if rss is not None:
                self.samples.append((time.time() - start, rss))
            self._stop_event.wait(self.interval)

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=2)

    @property
    def peak(self) -> float:
        return max((rss for _, rss in self.samples), default=0.0)

    @property
    def baseline(self) -> float:
        return self.samples[0][1] if self.samples else 0.0


def write_fixture(path: Path, size: int) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    cycle = bytes(range(256))
    h = hashlib.sha256()
    written = 0
    with open(path, "wb") as f:
        while written < size:
            n = min(1 << 20, size - written)
            block = (cycle * (n // 256 + 1))[:n]
            f.write(block)
            h.update(block)
            written += n
    return h.hexdigest()


def put_file(base: str, name: str, path: Path) -> None:
    parsed = urllib.parse.urlparse(base)
    conn = http.client.HTTPConnection(parsed.hostname or "127.0.0.1", parsed.port or 8000, timeout=600)
    size = path.stat().st_size
    conn.putrequest("PUT", f"{parsed.path.rstrip('/')}/objects/{name}")
    conn.putheader("Content-Length", str(size))
    conn.endheaders()
    with open(path, "rb") as f:
        while True:
            block = f.read(1 << 20)
            if not block:
                break
            conn.send(block)
    resp = conn.getresponse()
    body = resp.read()
    if resp.status not in (200, 201):
        raise RuntimeError(f"upload failed {resp.status}: {body[:300]!r}")
    print(f"  upload: {resp.status} {json.loads(body)['revision']} rev")


def download_discard(base: str, name: str) -> int:
    parsed = urllib.parse.urlparse(base)
    conn = http.client.HTTPConnection(parsed.hostname or "127.0.0.1", parsed.port or 8000, timeout=600)
    conn.request("GET", f"{parsed.path.rstrip('/')}/objects/{name}")
    resp = conn.getresponse()
    if resp.status != 200:
        raise RuntimeError(f"download failed {resp.status}: {resp.read()[:300]!r}")
    total = 0
    while True:
        block = resp.read(1 << 20)
        if not block:
            break
        total += len(block)
    return total


def compose(base: str, target: str, source: str, length: int) -> dict:
    parsed = urllib.parse.urlparse(base)
    payload = json.dumps(
        {"target": target, "segments": [{"source": source, "offset": 0, "length": length}]}
    ).encode()
    conn = http.client.HTTPConnection(parsed.hostname or "127.0.0.1", parsed.port or 8000, timeout=600)
    conn.request("POST", f"{parsed.path.rstrip('/')}/compose", body=payload,
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    body = resp.read()
    if resp.status != 200:
        raise RuntimeError(f"compose failed {resp.status}: {body[:300]!r}")
    return json.loads(body)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--pid", type=int, default=None)
    parser.add_argument("--size-mb", type=int, default=512)
    parser.add_argument("--work", default="/tmp/gsb-mem")
    parser.add_argument("--threshold-mib", type=float, default=300.0,
                        help="fail if peak RSS exceeds baseline + this many MiB")
    args = parser.parse_args()

    pid = args.pid or find_server_pid()
    if pid is None:
        print("ERROR: could not find uvicorn/app.main:app PID; pass --pid explicitly")
        return 2
    print(f"server PID: {pid}  (RSS readable: {read_rss_mib(pid) is not None})")

    work = Path(args.work)
    fixture = work / f"probe-{args.size_mb}m.bin"
    size = args.size_mb * 1024 * 1024
    if not fixture.exists() or fixture.stat().st_size != size:
        print(f"generating {args.size_mb} MiB probe fixture at {fixture} ...")
        write_fixture(fixture, size)

    # Warm up / health.
    parsed = urllib.parse.urlparse(args.base_url)
    hc = http.client.HTTPConnection(parsed.hostname or "127.0.0.1", parsed.port or 8000, timeout=10)
    hc.request("GET", "/health")
    assert hc.getresponse().status == 200

    sampler = RssSampler(pid)
    sampler.start()
    try:
        base_rss = read_rss_mib(pid) or sampler.baseline
        print(f"baseline RSS: {base_rss:.1f} MiB")

        print(f"phase 1/3: PUT {args.size_mb} MiB object (streaming upload) ...")
        t0 = time.time()
        put_file(args.base_url, "mem-probe", fixture)
        print(f"  done in {time.time() - t0:.1f}s; RSS now {read_rss_mib(pid):.1f} MiB")

        print(f"phase 2/3: GET download {args.size_mb} MiB (streaming, discarded) ...")
        t0 = time.time()
        got = download_discard(args.base_url, "mem-probe")
        print(f"  downloaded {got/1e6:.0f} MB in {time.time() - t0:.1f}s; RSS now {read_rss_mib(pid):.1f} MiB")

        print(f"phase 3/3: POST /compose {args.size_mb} MiB single segment ...")
        t0 = time.time()
        result = compose(args.base_url, "mem-probe-image", "mem-probe", size)
        print(f"  composed rev={result['revision']} sha={result['sha256'][:16]}… "
              f"in {time.time() - t0:.1f}s; RSS now {read_rss_mib(pid):.1f} MiB")
    finally:
        sampler.stop()

    peak = sampler.peak
    growth = peak - base_rss
    print("\n" + "=" * 70)
    print(f"RSS baseline : {base_rss:8.1f} MiB")
    print(f"RSS peak     : {peak:8.1f} MiB  ({len(sampler.samples)} samples)")
    print(f"RSS growth   : {growth:8.1f} MiB over {args.size_mb} MiB transfers")
    threshold = args.threshold_mib
    ok = growth < threshold
    print(f"threshold    : growth < {threshold:.0f} MiB -> {'PASS' if ok else 'FAIL'}")
    print("=" * 70)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
