"""Object naming rules and reversible on-disk key encoding.

Object names are restricted to a safe character set so that a name can never
escape the store directory (no ``/``, no ``..``, no NUL).  Pointer/lock file
names are URL-safe base64 of the UTF-8 object name.
"""

from __future__ import annotations

import base64
import re

NAME_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
BLOB_ID_RE = re.compile(r"^[0-9a-f]{64}$")


def validate_name(name: object) -> str:
    """Return *name* if it is a legal object name, otherwise raise ValueError."""
    if not isinstance(name, str) or not NAME_RE.fullmatch(name):
        raise ValueError(
            "object name must be 1-128 chars from [A-Za-z0-9._-] and contain "
            "no path separators"
        )
    if name in (".", ".."):
        raise ValueError("object name must not be '.' or '..'")
    return name


def name_key(name: str) -> str:
    """Encode an object name as a filesystem-safe, reversible key."""
    raw = base64.urlsafe_b64encode(name.encode("utf-8")).decode("ascii")
    return raw.rstrip("=")


def key_to_name(key: str) -> str:
    """Decode :func:`name_key` output back to the object name."""
    padded = key + "=" * (-len(key) % 4)
    return base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")


def validate_blob_id(blob_id: object) -> str:
    if not isinstance(blob_id, str) or not BLOB_ID_RE.fullmatch(blob_id):
        raise ValueError("blob id must be a 64-char lowercase sha256 hex string")
    return blob_id
