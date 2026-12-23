"""Crash points for the failure-injection suite. See control-plane/src/faults.ts."""

from __future__ import annotations

import os
import sys


def _parse(spec: str) -> dict[str, int]:
    armed: dict[str, int] = {}
    for item in filter(None, spec.split(",")):
        name, _, nth = item.partition("@")
        armed[name] = int(nth or 1)
    return armed


_armed = _parse(os.environ.get("PAWL_FAULTS", ""))


def fault(name: str) -> None:
    if name not in _armed:
        return
    _armed[name] -= 1
    if _armed[name] == 0:
        sys.stderr.write(f"[fault] {name}\n")
        sys.stderr.flush()
        os._exit(137)  # no finally blocks, no atexit, no buffers flushed
