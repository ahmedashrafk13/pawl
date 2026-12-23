"""JSON encoding for everything that crosses a process boundary."""

from __future__ import annotations

import dataclasses
import json
from typing import Any

from pydantic import BaseModel

from .errors import PayloadTooLarge

MAX_PAYLOAD_BYTES = 1024 * 1024


def _default(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return dataclasses.asdict(value)
    raise TypeError(f"{type(value).__name__} is not JSON serialisable; return plain data from steps")


def dumps(value: Any) -> str:
    # ASCII output, so length in characters is length in bytes, and lone
    # surrogates (which models do emit) survive the trip as escapes.
    text = json.dumps(value, default=_default, allow_nan=False, separators=(",", ":"))
    if len(text) > MAX_PAYLOAD_BYTES:
        raise PayloadTooLarge(f"payload is {len(text)} bytes, the limit is {MAX_PAYLOAD_BYTES}")
    return text


def loads(text: str | None) -> Any:
    return None if text is None else json.loads(text)
