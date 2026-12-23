"""Run Python that a model wrote.

The code runs in CPython compiled to WebAssembly. A WebAssembly guest has no
system calls: it can only use what the host hands it, and this host hands it a
read-only standard library and one empty scratch directory. There is no network,
no process creation, no host environment and no host filesystem to break out to.
CPU time, memory and output are capped from outside the guest.
"""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import tempfile
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
from typing import Any

from .install import is_installed

MB = 1024 * 1024
MAX_TEXT = 64 * 1024
MAX_FILES = 32


# Runs main.py and prints its errors without this wrapper's own stack frame, so
# that a model reading the traceback sees only its own code.
_BOOT = """\
import os, sys, traceback
os.chdir("/work")
try:
    with open("main.py", encoding="utf-8") as f:
        source = f.read()
    exec(compile(source, "main.py", "exec"), {"__name__": "__main__"})
except Exception as e:
    tb = e.__traceback__.tb_next
    traceback.print_exception(type(e), e, tb)
    sys.exit(1)
"""


class SandboxError(RuntimeError):
    """The sandbox itself failed. Errors in the sandboxed code are results, not exceptions."""


def _safe_name(name: str) -> str:
    path = PurePosixPath(name)
    if path.is_absolute() or ".." in path.parts or "\\" in name or ":" in name or not path.parts:
        raise ValueError(f"bad sandbox file name: {name!r}")
    return str(path)


def _read_text(path: Path) -> str:
    with path.open("rb") as handle:
        blob = handle.read(MAX_TEXT + 1)
    text = blob[:MAX_TEXT].decode("utf-8", "replace")
    return text + "\n[truncated]" if len(blob) > MAX_TEXT else text


def run_python(
    code: str,
    files: Mapping[str, str] | None = None,
    *,
    timeout_s: float = 10,
    memory_mb: int = 256,
    disk_mb: int = 16,
) -> dict[str, Any]:
    """Runs ``code`` with ``files`` in its working directory ``/work``.

    Returns ``ok``, ``exit_code``, ``stdout``, ``stderr``, the text ``files`` the
    code created or changed, and ``limit``: which cap stopped it, if any.
    """
    if not is_installed():
        raise SandboxError("sandbox runtime missing; run: python -m pawl.sandbox.install")
    inputs = {_safe_name(name): text for name, text in (files or {}).items()}
    with tempfile.TemporaryDirectory(prefix="pawl-sandbox-", ignore_cleanup_errors=True) as tmp:
        root = Path(tmp)
        work = root / "work"
        work.mkdir()
        for name, text in inputs.items():
            target = work / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8", newline="")
        (work / "main.py").write_text(code, encoding="utf-8")
        boot = root / "boot"
        boot.mkdir()
        (boot / "run.py").write_text(_BOOT, encoding="utf-8")

        request = {
            "root": str(root),
            "timeout_s": timeout_s,
            "memory_bytes": memory_mb * MB,
            "disk_bytes": disk_mb * MB,
        }
        # The guest cannot see environment variables, and neither can the host
        # process: API keys in the worker's environment stop here.
        keep = ("SYSTEMROOT", "PATH", "HOME", "USERPROFILE", "TEMP", "TMP", "PAWL_SANDBOX_DIR")
        env = {k: v for k, v in os.environ.items() if k.upper() in keep}
        try:
            host = subprocess.run(
                [sys.executable, "-m", "pawl.sandbox.host"],
                input=json.dumps(request).encode(),
                capture_output=True,
                env=env,
                timeout=timeout_s + 120,  # the first ever run also compiles CPython
            )
        except subprocess.TimeoutExpired as exc:
            raise SandboxError("sandbox host hung") from exc
        if host.returncode != 0:
            raise SandboxError(f"sandbox host died: {host.stderr.decode(errors='replace')[-2000:]}")
        outcome: dict[str, Any] = json.loads(host.stdout)
        return {
            "ok": outcome["exit_code"] == 0 and outcome["limit"] is None,
            **outcome,
            "stdout": _read_text(root / "stdout"),
            "stderr": _read_text(root / "stderr"),
            "files": _collect(work, inputs),
        }


def _collect(work: Path, inputs: Mapping[str, str]) -> dict[str, str]:
    """Reads back new and changed files. Never follows links: the guest may have
    planted one that points at a host file it could not open itself."""
    found: dict[str, str] = {}
    for directory, subdirs, names in os.walk(work, followlinks=False):
        subdirs.sort()
        for name in sorted(names):
            path = Path(directory) / name
            relative = path.relative_to(work).as_posix()
            if relative == "main.py" or len(found) >= MAX_FILES or not stat.S_ISREG(path.lstat().st_mode):
                continue
            text = _read_text(path)
            if inputs.get(relative) != text:
                found[relative] = text
    return found
