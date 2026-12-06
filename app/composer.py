"""Bounded-memory byte-range copying used by image composition.

The copy loop never holds more than ``chunk_size`` bytes at a time (default
1 MiB), so composing a multi-gigabyte image uses constant working memory with
respect to object/image size.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import BinaryIO

from .errors import CompositionFailed

DEFAULT_CHUNK_SIZE = 1 << 20  # 1 MiB


def copy_range(
    src_path: Path,
    dst: BinaryIO,
    offset: int,
    length: int,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    hasher: "hashlib._Hash | None" = None,
) -> int:
    """Copy exactly *length* bytes from *src_path*[offset:offset+length] to *dst*.

    Returns the number of bytes copied (equals *length*).  Updates *hasher*
    with every copied chunk when provided.  Raises
    :class:`CompositionFailed` if the source file ends early.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    copied = 0
    with open(src_path, "rb") as src:
        src.seek(offset)
        remaining = length
        while remaining > 0:
            read_size = min(chunk_size, remaining)
            chunk = src.read(read_size)
            if not chunk:
                raise CompositionFailed(
                    f"unexpected EOF while reading {src_path} at byte "
                    f"{offset + copied}; wanted {length} bytes"
                )
            dst.write(chunk)
            if hasher is not None:
                hasher.update(chunk)
            copied += len(chunk)
            remaining -= len(chunk)
    if copied != length:  # defensive; the loop above already guarantees this
        raise CompositionFailed(
            f"short copy for {src_path}: copied {copied}, expected {length}"
        )
    return copied


def iter_file_chunks(
    path: Path,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    start: int = 0,
    length: int | None = None,
):
    """Yield fixed-size byte chunks from *path*, optionally a byte range.

    A generator so HTTP downloads can stream straight to the socket without
    buffering the whole object.
    """
    with open(path, "rb") as f:
        if start:
            f.seek(start)
        remaining = length if length is not None else None
        while True:
            if remaining is not None:
                if remaining <= 0:
                    break
                chunk = f.read(min(chunk_size, remaining))
            else:
                chunk = f.read(chunk_size)
            if not chunk:
                break
            yield chunk
            if remaining is not None:
                remaining -= len(chunk)
