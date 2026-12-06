"""Pydantic request/response schemas for the HTTP API."""

from __future__ import annotations

from pydantic import BaseModel, Field, field_validator

from .naming import validate_name


class SegmentIn(BaseModel):
    """One fragment range, consumed in request order.

    ``offset``/``length`` are byte offsets into the *accepted* source version.
    """

    source: str = Field(..., min_length=1, max_length=128, description="Source object name")
    offset: int = Field(..., ge=0, description="Start byte in the source object")
    length: int = Field(..., ge=1, description="Number of bytes to read")

    @field_validator("source")
    @classmethod
    def _validate_source_name(cls, value: str) -> str:
        return validate_name(value)


class ComposeRequest(BaseModel):
    """Composition request: one target plus an ordered list of ranges."""

    target: str = Field(..., min_length=1, max_length=128, description="Target object name")
    segments: list[SegmentIn] = Field(
        ..., min_length=1, max_length=2048, description="Ordered fragment segments"
    )

    @field_validator("target")
    @classmethod
    def _validate_target_name(cls, value: str) -> str:
        return validate_name(value)


class ObjectMetaOut(BaseModel):
    name: str
    revision: int = Field(..., description="Monotonic per-name revision, starting at 1")
    size: int
    sha256: str
    updated_at: str


class ObjectListOut(BaseModel):
    count: int
    objects: list[ObjectMetaOut]


class SegmentOut(BaseModel):
    source: str
    offset: int
    length: int
    source_revision: int = Field(..., description="Source revision pinned at acceptance")
    source_sha256: str = Field(..., description="Pinned source blob checksum")


class ComposeResponse(BaseModel):
    target: str
    revision: int
    size: int
    sha256: str
    created: bool = Field(..., description="True when the target did not exist at acceptance")
    segments: list[SegmentOut]


class HealthOut(BaseModel):
    status: str
    store_dir: str
    object_count: int
