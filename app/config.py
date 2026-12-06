"""Configuration for the local disk object store.

All paths can be overridden with environment variables so the same image works
both in Docker Compose (``STORE_DIR=/data/store``) and in a local checkout.
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class Settings:
    """Runtime settings read from the environment at import time."""

    def __init__(self) -> None:
        self.store_dir: Path = Path(
            os.environ.get("STORE_DIR", str(PROJECT_ROOT / "data" / "store"))
        )
        # Chunk size used by every streaming read/write path (1 MiB default).
        # Memory footprint of a transfer is O(chunk_size), never O(object size).
        self.chunk_size: int = int(os.environ.get("CHUNK_SIZE", str(1 << 20)))
        # Blocking flock is used for metadata critical sections; this is only a
        # safety bound for lock acquisition loops in tests/tooling.
        self.lock_poll_interval: float = float(
            os.environ.get("LOCK_POLL_INTERVAL", "0.05")
        )

    def ensure_dirs(self) -> None:
        self.store_dir.mkdir(parents=True, exist_ok=True)


settings = Settings()
