"""Memory-bound tests for the streaming copy/download primitives.

The requirement: during composition and download, process memory occupied by
the body must not grow with object size.  These tests pin the chunk-level
allocation bound with ``tracemalloc``; the live RSS probe
(``scripts/memory_probe.py``) measures the real uvicorn process.
"""

from __future__ import annotations

import tracemalloc

from app.composer import copy_range, iter_file_chunks


def _write_fixture(path, size: int, chunk: int = 1 << 20) -> None:
    cycle = bytes(range(256))
    written = 0
    with open(path, "wb") as f:
        while written < size:
            n = min(chunk, size - written)
            f.write((cycle * (n // 256 + 1))[:n])
            written += n


def test_copy_range_peak_python_alloc_is_bounded(tmp_path):
    size = 32 * 1024 * 1024  # 32 MiB, far larger than the 1 MiB chunk
    src = tmp_path / "src.bin"
    dst = tmp_path / "dst.bin"
    _write_fixture(src, size)

    tracemalloc.start()
    try:
        with open(dst, "wb") as out:
            copied = copy_range(src, out, 0, size, chunk_size=1 << 20)
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert copied == size
    assert dst.stat().st_size == size
    # A whole-file buffer would cost ~32 MiB; the chunked loop must stay well
    # below 8 MiB of traced Python allocations (one chunk + writer buffers).
    assert peak < 8 * 1024 * 1024, f"peak traced memory {peak} bytes is too high"


def test_iter_file_chunks_is_bounded_and_correct(tmp_path):
    size = 20 * 1024 * 1024
    src = tmp_path / "big.bin"
    _write_fixture(src, size)

    tracemalloc.start()
    try:
        total = 0
        for chunk in iter_file_chunks(src, chunk_size=256 * 1024):
            total += len(chunk)
            assert len(chunk) <= 256 * 1024
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert total == size
    assert peak < 4 * 1024 * 1024, f"peak traced memory {peak} bytes is too high"


def test_iter_file_chunks_range(tmp_path):
    src = tmp_path / "r.bin"
    src.write_bytes(bytes(range(256)) * 100)  # 25_600 bytes
    chunks = list(iter_file_chunks(src, chunk_size=4096, start=1000, length=5000))
    data = b"".join(chunks)
    assert data == (bytes(range(256)) * 100)[1000:6000]
    assert all(len(c) <= 4096 for c in chunks)
