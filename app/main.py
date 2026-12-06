"""FastAPI application: disk object library + streaming image composition.

Run locally::

    STORE_DIR=./data/store uvicorn app.main:app --host 0.0.0.0 --port 8000

or via Docker Compose (see ``docker-compose.yml``).
"""

from __future__ import annotations

import re
from email.utils import format_datetime
from typing import Any

import anyio
from fastapi import Depends, FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response, StreamingResponse

from .config import settings
from .errors import RangeOutOfBounds, StoreError
from .schemas import (
    ComposeRequest,
    ComposeResponse,
    HealthOut,
    ObjectListOut,
    ObjectMetaOut,
)
from .store import ObjectStore

app = FastAPI(
    title="GSB Firmware Object Library",
    version="1.0.0",
    description=(
        "Local disk object store with upload-overwrite/download and "
        "pinned-version, atomic-target image composition. "
        "All transfer paths stream in fixed-size chunks."
    ),
)

# The process-wide store. Tests override the ``get_store`` dependency with a
# temporary-directory instance.
store = ObjectStore(settings.store_dir, chunk_size=settings.chunk_size)


def get_store() -> ObjectStore:
    return store


# ----------------------------------------------------------------- error JSON


def _error_response(exc: StoreError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error": {
                "code": exc.code,
                "message": exc.message,
                "details": exc.details,
            }
        },
    )


@app.exception_handler(StoreError)
async def handle_store_error(_request: Request, exc: StoreError) -> JSONResponse:
    return _error_response(exc)


@app.exception_handler(RequestValidationError)
async def handle_validation_error(
    _request: Request, exc: RequestValidationError
) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "code": "validation_error",
                "message": "request validation failed",
                "details": {"errors": jsonable_encoder(exc.errors())},
            }
        },
    )


# ------------------------------------------------------------------- helpers

_RANGE_RE = re.compile(r"^bytes=(\d*)-(\d*)$")


def parse_single_range(header: str | None, size: int) -> tuple[int, int] | None:
    """Parse one ``bytes=start-end`` / suffix range.

    Returns ``(start, end)`` inclusive, clamped to the object size, or ``None``
    when no Range header is present.  Raises :class:`StoreError` (416) for
    malformed or unsatisfiable ranges.
    """
    if not header:
        return None
    match = _RANGE_RE.match(header.strip())
    if not match:
        raise RangeOutOfBounds(f"unsupported Range header: {header!r}")
    start_raw, end_raw = match.groups()
    if start_raw == "" and end_raw == "":
        raise RangeOutOfBounds(f"malformed Range header: {header!r}")
    if start_raw == "":
        # Suffix range: bytes=-N -> last N bytes.
        suffix = int(end_raw)
        if suffix <= 0:
            raise RangeOutOfBounds("suffix range length must be positive")
        start = max(0, size - suffix)
        end = size - 1
    else:
        start = int(start_raw)
        end = int(end_raw) if end_raw else size - 1
        if start >= size:
            raise RangeOutOfBounds(
                f"range start {start} is beyond object size {size}",
                details={"start": start, "size": size},
            )
        end = min(end, size - 1)
    if start > end:
        raise RangeOutOfBounds(f"unsatisfiable range {header!r} for size {size}")
    return start, end


def _http_date(updated_at: str) -> str:
    from datetime import datetime

    dt = datetime.fromisoformat(updated_at.replace("Z", "+00:00"))
    return format_datetime(dt, usegmt=True)


def _download_headers(meta: Any, extra: dict[str, str] | None = None) -> dict[str, str]:
    headers = {
        "ETag": f'"{meta.sha256}"',
        "Last-Modified": _http_date(meta.updated_at),
        "X-Object-Revision": str(meta.revision),
        "Accept-Ranges": "bytes",
        "Content-Disposition": f'attachment; filename="{meta.name}"',
    }
    if extra:
        headers.update(extra)
    return headers


# --------------------------------------------------------------------- system


@app.get("/", tags=["system"])
def root() -> dict[str, Any]:
    return {
        "service": "gsb-firmware-object-library",
        "version": app.version,
        "docs": "/docs",
        "endpoints": [
            "PUT  /objects/{name}           upload/overwrite (raw body, streaming)",
            "GET  /objects                  list objects and metadata",
            "GET  /objects/{name}/meta      object metadata",
            "HEAD /objects/{name}           download headers",
            "GET  /objects/{name}           download (streaming, supports Range)",
            "POST /compose                  compose target from ordered ranges",
            "GET  /health                   readiness/liveness probe",
        ],
    }


@app.get("/health", response_model=HealthOut, tags=["system"])
def health(s: ObjectStore = Depends(get_store)) -> HealthOut:
    return HealthOut(
        status="ok",
        store_dir=str(s.root),
        object_count=len(s.list_objects()),
    )


# ------------------------------------------------------------------- objects


@app.put("/objects/{name}", tags=["objects"], response_model=ObjectMetaOut)
async def put_object(
    name: str,
    request: Request,
    s: ObjectStore = Depends(get_store),
) -> JSONResponse:
    """Upload (create) or overwrite an object.

    The request body is consumed as an async byte stream and written to a
    temp blob in fixed-size chunks; the server never buffers the whole body.
    Returns ``201`` for a new object and ``200`` for an overwrite.
    """
    meta, created = await s.upload_object(name, request.stream())
    return JSONResponse(status_code=201 if created else 200, content=meta.model_dump())


@app.get("/objects", response_model=ObjectListOut, tags=["objects"])
def list_objects(s: ObjectStore = Depends(get_store)) -> ObjectListOut:
    metas = s.list_objects()
    return ObjectListOut(count=len(metas), objects=metas)


@app.get("/objects/{name}/meta", response_model=ObjectMetaOut, tags=["objects"])
def get_object_meta(name: str, s: ObjectStore = Depends(get_store)) -> ObjectMetaOut:
    return s.current_version(name).to_meta()


@app.head("/objects/{name}", tags=["objects"])
def head_object(name: str, s: ObjectStore = Depends(get_store)) -> Response:
    meta = s.current_version(name)
    headers = _download_headers(
        meta,
        {"Content-Length": str(meta.size), "Content-Type": "application/octet-stream"},
    )
    return Response(status_code=200, headers=headers)


@app.get("/objects/{name}", tags=["objects"])
def get_object(
    name: str,
    request: Request,
    s: ObjectStore = Depends(get_store),
) -> StreamingResponse:
    """Download the current version of an object, streamed in 1 MiB chunks.

    Supports a single ``Range: bytes=...`` request (206).  Memory use is
    independent of the object size.
    """
    pointer = s.current_version(name)
    range_spec = parse_single_range(request.headers.get("range"), pointer.size)

    if range_spec is None:
        headers = _download_headers(
            pointer,
            {"Content-Length": str(pointer.size)},
        )
        return StreamingResponse(
            s.iter_object_chunks(pointer),
            status_code=200,
            media_type="application/octet-stream",
            headers=headers,
        )

    start, end = range_spec
    length = end - start + 1
    headers = _download_headers(
        pointer,
        {
            "Content-Length": str(length),
            "Content-Range": f"bytes {start}-{end}/{pointer.size}",
        },
    )
    return StreamingResponse(
        s.iter_object_chunks(pointer, start=start, length=length),
        status_code=206,
        media_type="application/octet-stream",
        headers=headers,
    )


# ------------------------------------------------------------------ compose


@app.post("/compose", response_model=ComposeResponse, status_code=200, tags=["compose"])
async def compose_image(
    request: ComposeRequest,
    s: ObjectStore = Depends(get_store),
) -> ComposeResponse:
    """Compose *target* from the ordered segment ranges.

    Acceptance pins the source revisions; assembly streams to a staging file;
    the target is replaced atomically only after the image is complete and
    its revision still matches the accepted baseline (else 409).

    The blocking disk I/O runs in the AnyIO worker thread so the event loop
    keeps serving uploads/downloads while a large image is assembled.
    """
    return await anyio.to_thread.run_sync(s.compose, request)
