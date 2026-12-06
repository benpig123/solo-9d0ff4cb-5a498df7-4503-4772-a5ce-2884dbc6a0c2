"""Domain errors carrying the HTTP status code and a machine-readable code."""

from __future__ import annotations

from typing import Any


class StoreError(Exception):
    """Base class for all expected store/composition failures."""

    status_code: int = 500
    code: str = "store_error"

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details: dict[str, Any] = details or {}


class ObjectNameError(StoreError):
    status_code = 400
    code = "invalid_object_name"


class ObjectNotFound(StoreError):
    status_code = 404
    code = "object_not_found"


class RangeOutOfBounds(StoreError):
    status_code = 416
    code = "range_out_of_bounds"


class TargetConflict(StoreError):
    """The target object was committed by another request after acceptance."""

    status_code = 409
    code = "target_conflict"


class CompositionFailed(StoreError):
    status_code = 500
    code = "composition_failed"


class MetadataCorrupt(StoreError):
    status_code = 500
    code = "metadata_corrupt"
