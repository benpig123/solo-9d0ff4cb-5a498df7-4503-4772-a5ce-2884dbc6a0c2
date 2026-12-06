"""Local disk object library with versioned blobs and optimistic target CAS.

On-disk layout (all under ``STORE_DIR``)::

    blobs/<sha256>            immutable, content-addressed object versions
    blobs/.upload-<uuid>.part  in-flight upload temp files (same filesystem)
    names/<b64(name)>.json    current pointer: name/revision/blob/size/sha
    locks/<b64(name)>.lock    per-name ``flock`` file (multi-process safe)
    staging/compose-<uuid>.part  fully assembled image before atomic publish

Concurrency model
-----------------
* Every successful upload commits a new immutable blob and atomically replaces
  the name pointer, bumping a monotonic ``revision`` under the per-name lock.
* Composition *acceptance* resolves all source pointers and the target baseline
  while holding the involved name locks in deterministic key order; the pinned
  blob paths are then used for the whole (potentially long) streaming assembly,
  with no locks held.  Source overwrites therefore never change the bytes a
  composition reads: old blobs are immutable and retained.
* Commit re-takes the target lock and compares the current target revision
  with the accepted baseline (compare-and-swap).  A mismatch means another
  request committed the target first -> :class:`TargetConflict` (HTTP 409),
  the staged image is discarded and the existing target stays intact.
* The assembled image is published by an atomic ``os.replace`` of the staging
  file into ``blobs/`` followed by an atomic pointer replacement, so readers
  never observe a half-written target.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import AsyncIterator, Iterator

import anyio

from .composer import copy_range, iter_file_chunks
from .config import settings
from .errors import (
    CompositionFailed,
    MetadataCorrupt,
    ObjectNameError,
    ObjectNotFound,
    RangeOutOfBounds,
    StoreError,
    TargetConflict,
)
from .naming import name_key, validate_blob_id, validate_name
from .schemas import ComposeResponse, ObjectMetaOut, SegmentOut

_POINTER_FIELDS = ("name", "revision", "blob", "size", "sha256", "updated_at")


def check_name(name: object) -> str:
    """Validate an API/direct-call name, mapping ValueError to HTTP 400."""
    try:
        return validate_name(name)
    except ValueError as exc:
        raise ObjectNameError(str(exc), details={"name": name if isinstance(name, str) else None}) from exc


def utcnow_iso() -> str:
    """UTC timestamp with millisecond-ish precision and a trailing Z."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def fsync_dir(path: Path) -> None:
    """Fsync a directory so renames/replacements are durable where supported."""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def sha256_file(path: Path, chunk_size: int = 1 << 20) -> tuple[str, int]:
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
            size += len(chunk)
    return h.hexdigest(), size


@dataclass(frozen=True)
class Pointer:
    """Current version pointer for one object name."""

    name: str
    revision: int
    blob: str  # sha256 hex of the immutable blob file
    size: int
    sha256: str
    updated_at: str

    def to_meta(self) -> ObjectMetaOut:
        return ObjectMetaOut(
            name=self.name,
            revision=self.revision,
            size=self.size,
            sha256=self.sha256,
            updated_at=self.updated_at,
        )


@dataclass(frozen=True)
class PinnedSegment:
    source: str
    offset: int
    length: int
    blob_path: Path
    source_revision: int
    source_sha256: str


@dataclass(frozen=True)
class ComposePlan:
    target: str
    segments: list[PinnedSegment]
    base_revision: int  # target revision at acceptance; 0 means absent


class ObjectStore:
    """Disk-backed object library plus the streaming composition engine."""

    def __init__(self, root: str | Path | None = None, chunk_size: int | None = None) -> None:
        self.root = Path(root) if root is not None else settings.store_dir
        self.blobs_dir = self.root / "blobs"
        self.names_dir = self.root / "names"
        self.locks_dir = self.root / "locks"
        self.staging_dir = self.root / "staging"
        for directory in (
            self.blobs_dir,
            self.names_dir,
            self.locks_dir,
            self.staging_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)
        self.chunk_size = int(chunk_size) if chunk_size else settings.chunk_size

    # ------------------------------------------------------------------ paths

    def _pointer_path(self, name: str) -> Path:
        return self.names_dir / f"{name_key(name)}.json"

    def _lock_path(self, name: str) -> Path:
        return self.locks_dir / f"{name_key(name)}.lock"

    def blob_path(self, blob_id: str) -> Path:
        return self.blobs_dir / validate_blob_id(blob_id)

    # ------------------------------------------------------------------ locks

    @contextmanager
    def name_lock(self, name: str) -> Iterator[None]:
        """Exclusive ``flock`` on the per-name lock file.

        The lock is only held for short metadata read/write sections; never
        across the long composition copy or a network transfer.
        """
        check_name(name)
        lock_path = self._lock_path(name)
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    # ------------------------------------------------------------- pointers

    def _read_pointer_unlocked(self, name: str) -> Pointer | None:
        path = self._pointer_path(name)
        if not path.exists():
            return None
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            return Pointer(**{field: data[field] for field in _POINTER_FIELDS})
        except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
            raise MetadataCorrupt(
                f"pointer file for {name!r} is unreadable: {exc}",
                details={"name": name, "path": str(path)},
            ) from exc

    def _write_pointer_unlocked(self, pointer: Pointer) -> None:
        target = self._pointer_path(pointer.name)
        tmp = self.names_dir / f".{target.name}.tmp-{uuid.uuid4().hex}"
        payload = json.dumps(asdict(pointer), ensure_ascii=False, sort_keys=True)
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, target)  # atomic on the same filesystem
        fsync_dir(self.names_dir)

    def current_version(self, name: str) -> Pointer:
        """Return the current pointer for *name* or raise ObjectNotFound."""
        check_name(name)
        pointer = self._read_pointer_unlocked(name)
        if pointer is None:
            raise ObjectNotFound(f"object {name!r} does not exist")
        return pointer

    def list_objects(self) -> list[ObjectMetaOut]:
        metas: list[ObjectMetaOut] = []
        for path in self.names_dir.glob("*.json"):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                metas.append(
                    Pointer(**{field: data[field] for field in _POINTER_FIELDS}).to_meta()
                )
            except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                # Ignore stray/partial files; atomic rename means real pointers
                # are always complete.
                continue
        metas.sort(key=lambda m: m.name)
        return metas

    # --------------------------------------------------------------- uploads

    async def upload_object(
        self, name: str, chunks: AsyncIterator[bytes]
    ) -> tuple[ObjectMetaOut, bool]:
        """Stream an upload body to a temp blob and publish a new revision.

        Memory use is bounded by the incoming chunk size plus one disk write
        buffer; the whole body is never buffered.
        """
        name = check_name(name)
        tmp_path = self.blobs_dir / f".upload-{uuid.uuid4().hex}.part"
        hasher = hashlib.sha256()
        size = 0
        try:
            async with await anyio.open_file(tmp_path, "wb") as out:
                async for chunk in chunks:
                    if not chunk:
                        continue
                    hasher.update(chunk)
                    size += len(chunk)
                    await out.write(chunk)
                await out.flush()
            with open(tmp_path, "rb") as f:
                os.fsync(f.fileno())
            return self._publish_blob(name, tmp_path, hasher.hexdigest(), size)
        except BaseException:
            self._quiet_unlink(tmp_path)
            raise

    def put_bytes(self, name: str, data: bytes) -> ObjectMetaOut:
        """Synchronous helper for tests and small setup payloads."""
        name = check_name(name)
        digest = hashlib.sha256(data).hexdigest()
        tmp_path = self.blobs_dir / f".upload-{uuid.uuid4().hex}.part"
        try:
            with open(tmp_path, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            meta, _created = self._publish_blob(name, tmp_path, digest, len(data))
            return meta
        except BaseException:
            self._quiet_unlink(tmp_path)
            raise

    def put_file(self, name: str, src_path: str | Path) -> ObjectMetaOut:
        """Publish an existing local file as a new object version (test/tooling)."""
        name = check_name(name)
        src = Path(src_path)
        digest, size = sha256_file(src, self.chunk_size)
        tmp_path = self.blobs_dir / f".upload-{uuid.uuid4().hex}.part"
        try:
            with open(src, "rb") as fin, open(tmp_path, "wb") as fout:
                while True:
                    chunk = fin.read(self.chunk_size)
                    if not chunk:
                        break
                    fout.write(chunk)
                fout.flush()
                os.fsync(fout.fileno())
            meta, _created = self._publish_blob(name, tmp_path, digest, size)
            return meta
        except BaseException:
            self._quiet_unlink(tmp_path)
            raise

    def _publish_blob(
        self, name: str, tmp_path: Path, digest: str, size: int
    ) -> tuple[ObjectMetaOut, bool]:
        """Move a complete temp blob into the content store and bump revision."""
        with self.name_lock(name):
            old = self._read_pointer_unlocked(name)
            final_blob = self.blobs_dir / digest
            if final_blob.exists():
                # Identical content already exists (content-addressed dedup).
                self._quiet_unlink(tmp_path)
            else:
                os.replace(tmp_path, final_blob)
                fsync_dir(self.blobs_dir)
            revision = old.revision + 1 if old is not None else 1
            pointer = Pointer(
                name=name,
                revision=revision,
                blob=digest,
                size=size,
                sha256=digest,
                updated_at=utcnow_iso(),
            )
            self._write_pointer_unlocked(pointer)
            return pointer.to_meta(), old is None

    # -------------------------------------------------------------- downloads

    def iter_object_chunks(self, pointer: Pointer, start: int = 0, length: int | None = None):
        """Stream the current blob (or a range of it) in bounded chunks."""
        return iter_file_chunks(
            self.blob_path(pointer.blob),
            chunk_size=self.chunk_size,
            start=start,
            length=length,
        )

    def read_object_bytes(self, name: str) -> bytes:
        """Load an object fully — test/helper only; API downloads stream."""
        pointer = self.current_version(name)
        return self.blob_path(pointer.blob).read_bytes()

    # ------------------------------------------------------------- composition

    def prepare_compose(self, request) -> ComposePlan:
        """Validate the request and pin the accepted source versions.

        Metadata locks for every involved name (sources + target) are acquired
        in deterministic key order and held only for the pointer resolution.
        The returned pinned blob paths remain valid immutable files even if the
        sources are overwritten immediately afterwards.
        """
        target = check_name(request.target)
        segment_specs = request.segments

        involved = {target}
        for seg in segment_specs:
            involved.add(check_name(seg.source))
        ordered = sorted(involved, key=name_key)

        fds: list[int] = []
        try:
            for object_name in ordered:
                lock_fd = os.open(self._lock_path(object_name), os.O_RDWR | os.O_CREAT, 0o644)
                fcntl.flock(lock_fd, fcntl.LOCK_EX)
                fds.append(lock_fd)

            pointers = {name: self._read_pointer_unlocked(name) for name in ordered}

            pinned: list[PinnedSegment] = []
            for seg in segment_specs:
                source = check_name(seg.source)
                pointer = pointers[source]
                if pointer is None:
                    raise ObjectNotFound(
                        f"source object {source!r} does not exist at acceptance",
                        details={"source": source},
                    )
                end = seg.offset + seg.length
                if seg.offset < 0 or seg.length <= 0 or end > pointer.size:
                    raise RangeOutOfBounds(
                        f"segment {source!r} requests bytes [{seg.offset}, {end}) "
                        f"but object size is {pointer.size}",
                        details={
                            "source": source,
                            "offset": seg.offset,
                            "length": seg.length,
                            "end": end,
                            "size": pointer.size,
                        },
                    )
                pinned.append(
                    PinnedSegment(
                        source=source,
                        offset=seg.offset,
                        length=seg.length,
                        blob_path=self.blob_path(pointer.blob),
                        source_revision=pointer.revision,
                        source_sha256=pointer.sha256,
                    )
                )

            target_pointer = pointers[target]
            base_revision = target_pointer.revision if target_pointer is not None else 0
            return ComposePlan(target=target, segments=pinned, base_revision=base_revision)
        finally:
            for lock_fd in reversed(fds):
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                finally:
                    os.close(lock_fd)

    def compose(self, request, after_pin=None) -> ComposeResponse:
        """Run a composition synchronously (executed in a worker thread by API).

        *after_pin*, when given, is called with the :class:`ComposePlan` after
        acceptance/pinning and before any bytes are copied; it exists to make
        deterministic interleaving tests possible.
        """
        plan = self.prepare_compose(request)
        if after_pin is not None:
            after_pin(plan)

        staging_path = self.staging_dir / f"compose-{uuid.uuid4().hex}.part"
        hasher = hashlib.sha256()
        total_size = 0
        try:
            with open(staging_path, "wb") as out:
                for segment in plan.segments:
                    total_size += copy_range(
                        segment.blob_path,
                        out,
                        segment.offset,
                        segment.length,
                        chunk_size=self.chunk_size,
                        hasher=hasher,
                    )
                out.flush()
                os.fsync(out.fileno())

            return self._commit_compose(plan, staging_path, hasher.hexdigest(), total_size)
        except TargetConflict:
            self._quiet_unlink(staging_path)
            raise
        except Exception as exc:  # assembly I/O failure etc.
            self._quiet_unlink(staging_path)
            if isinstance(exc, StoreError):
                raise
            raise CompositionFailed(f"composition failed: {exc}") from exc

    def _commit_compose(
        self,
        plan: ComposePlan,
        staging_path: Path,
        digest: str,
        size: int,
    ) -> ComposeResponse:
        """Compare-and-swap the target revision and atomically publish."""
        with self.name_lock(plan.target):
            current = self._read_pointer_unlocked(plan.target)
            current_revision = current.revision if current is not None else 0
            if current_revision != plan.base_revision:
                raise TargetConflict(
                    f"target {plan.target!r} was successfully written by another "
                    f"request during composition: accepted revision "
                    f"{plan.base_revision}, current revision {current_revision}",
                    details={
                        "target": plan.target,
                        "accepted_revision": plan.base_revision,
                        "current_revision": current_revision,
                    },
                )

            final_blob = self.blobs_dir / digest
            if final_blob.exists():
                # The assembled image is byte-identical to an existing blob.
                self._quiet_unlink(staging_path)
            else:
                os.replace(staging_path, final_blob)
                fsync_dir(self.blobs_dir)

            revision = current_revision + 1
            created = current is None
            pointer = Pointer(
                name=plan.target,
                revision=revision,
                blob=digest,
                size=size,
                sha256=digest,
                updated_at=utcnow_iso(),
            )
            self._write_pointer_unlocked(pointer)

        segments = [
            SegmentOut(
                source=seg.source,
                offset=seg.offset,
                length=seg.length,
                source_revision=seg.source_revision,
                source_sha256=seg.source_sha256,
            )
            for seg in plan.segments
        ]
        return ComposeResponse(
            target=plan.target,
            revision=revision,
            size=size,
            sha256=digest,
            created=created,
            segments=segments,
        )

    @staticmethod
    def _quiet_unlink(path: Path) -> None:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass
