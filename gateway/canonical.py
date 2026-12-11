"""Canonical JSON, so equal data always hashes the same."""

import hashlib
import json
from typing import Any


def dumps(value: Any) -> str:
    """Serialise with sorted keys, no whitespace, ASCII only (lone surrogates can't break the DB write).

    @param value - JSON-serialisable value
    @returns - Canonical JSON text
    """
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, default=str)


def sha256(text: str) -> str:
    """Hex sha256 of a string.

    @param text - Input text
    @returns - Hex digest
    """
    return hashlib.sha256(text.encode()).hexdigest()
