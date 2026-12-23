"""Fetch the pinned CPython-WASI build used by the sandbox.

    python -m pawl.sandbox.install

The archive is verified against a hard-coded SHA-256 before it is unpacked, and
unpacked with a path check, so a swapped or tampered release fails closed.
"""

from __future__ import annotations

import hashlib
import io
import os
import tempfile
import urllib.request
import zipfile
from pathlib import Path

VERSION = "3.14.11"
URL = f"https://github.com/brettcannon/cpython-wasi-build/releases/download/v{VERSION}/python-{VERSION}-wasi_sdk-24.zip"
SHA256 = "b14b2a33a64ab8b48cc21ab0fcc87d6164de8b60edb174d75a031ccea5112a81"


def runtime_dir() -> Path:
    override = os.environ.get("PAWL_SANDBOX_DIR")
    root = Path(override) if override else Path.home() / ".cache" / "pawl"
    return root / f"cpython-wasi-{VERSION}"


def is_installed() -> bool:
    return (runtime_dir() / ".complete").exists()


def install() -> Path:
    target = runtime_dir()
    if is_installed():
        return target
    with urllib.request.urlopen(URL, timeout=120) as response:
        blob = response.read()
    digest = hashlib.sha256(blob).hexdigest()
    if digest != SHA256:
        raise RuntimeError(f"sandbox runtime checksum mismatch: got {digest}")
    target.mkdir(parents=True, exist_ok=True)
    root = target.resolve()
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        for member in archive.infolist():
            if not (root / member.filename).resolve().is_relative_to(root):
                raise RuntimeError(f"unsafe path in archive: {member.filename}")
        archive.extractall(root)
    _warm(target)
    (target / ".complete").write_text(SHA256)
    return target


# What model-written code tends to import.
_COMMON = (
    "argparse ast base64 bisect calendar collections copy csv dataclasses datetime decimal difflib enum"
    " fractions functools hashlib heapq inspect io itertools json math operator os pathlib random re"
    " statistics string struct textwrap time traceback typing unicodedata uuid"
)


def _warm(target: Path) -> None:
    """Compiles WebAssembly to machine code and the common stdlib to bytecode.

    This is the only time the guest may write to its standard library, and it
    runs our code, not a model's.
    """
    from .host import execute

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        root = Path(tmp)
        (root / "work").mkdir()
        (root / "boot").mkdir()
        (root / "boot" / "run.py").write_text("\n".join(f"import {name}" for name in _COMMON.split()))
        outcome = execute(root, 300, 512 * 1024 * 1024, 64 * 1024 * 1024, warming=True)
        if outcome["exit_code"] != 0:
            raise RuntimeError(f"sandbox self-test failed: {(root / 'stderr').read_text(errors='replace')[-1000:]}")


if __name__ == "__main__":
    print(install())
