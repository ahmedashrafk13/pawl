"""Runs one untrusted program inside WebAssembly. Internal: started by run_python.

Lives in its own process so that a runtime crash, or memory the runtime itself
needs, never touches the worker.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from importlib.metadata import version
from pathlib import Path

import wasmtime

from .install import runtime_dir

WASM_PAGE = 65536


def _module(engine: wasmtime.Engine) -> wasmtime.Module:
    """Compiling CPython takes a while, so the machine code is cached on disk."""
    root = runtime_dir()
    cached = root / f"python-{version('wasmtime')}-{sys.platform}.cwasm"
    if cached.exists():
        return wasmtime.Module.deserialize_file(engine, str(cached))
    module = wasmtime.Module.from_file(engine, str(root / "python.wasm"))
    partial = cached.with_suffix(f".{os.getpid()}.tmp")
    partial.write_bytes(module.serialize())
    try:
        os.replace(partial, cached)
    except OSError:  # another process won the race and has it open
        partial.unlink(missing_ok=True)
    return module


def _usage(work: Path) -> int:
    total = 0
    for path in work.rglob("*"):
        try:
            total += path.lstat().st_size
        except OSError:
            continue
    return total


def execute(
    root: Path, timeout_s: float, memory_bytes: int, disk_bytes: int, *, warming: bool = False
) -> dict[str, object]:
    config = wasmtime.Config()
    config.epoch_interruption = True
    engine = wasmtime.Engine(config)
    module = _module(engine)

    work = root / "work"
    wasi = wasmtime.WasiConfig()
    # -I: ignore the environment and never import from the current directory.
    wasi.argv = ["python", "-I", "-X", "utf8", "/boot/run.py"]
    wasi.env = [("PYTHONHOME", "/")]
    wasi.stdout_file = str(root / "stdout")
    wasi.stderr_file = str(root / "stderr")
    # The guest's entire filesystem. Everything else simply has no name in there.
    wasi.preopen_dir(str(runtime_dir() / "lib"), "/lib", fs_mutable=warming)
    wasi.preopen_dir(str(root / "boot"), "/boot", fs_mutable=False)
    wasi.preopen_dir(str(work), "/work")

    store = wasmtime.Store(engine)
    store.set_wasi(wasi)
    store.set_limits(memory_size=memory_bytes)
    store.set_epoch_deadline(1)

    linker = wasmtime.Linker(engine)
    linker.define_wasi()
    instance = linker.instantiate(store, module)

    limit: str | None = None
    finished = threading.Event()
    started = time.monotonic()

    def watch() -> None:
        nonlocal limit
        while not finished.wait(0.05):
            if time.monotonic() - started > timeout_s:
                limit = "time"
            elif _usage(root) > disk_bytes:
                limit = "output"
            if limit:
                engine.increment_epoch()  # traps the guest at its next loop or call
                return

    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    exit_code = 0
    try:
        instance.exports(store)["_start"](store)
    except wasmtime.ExitTrap as trap:
        exit_code = trap.code
    except (wasmtime.Trap, wasmtime.WasmtimeError):
        exit_code = 1
    finally:
        finished.set()
        watcher.join()
    peak = instance.exports(store)["memory"].size(store) * WASM_PAGE
    return {
        "exit_code": exit_code,
        "limit": limit,
        "duration_ms": round((time.monotonic() - started) * 1000),
        "memory_bytes": peak,
    }


if __name__ == "__main__":
    request = json.load(sys.stdin)
    outcome = execute(Path(request["root"]), request["timeout_s"], request["memory_bytes"], request["disk_bytes"])
    json.dump(outcome, sys.stdout)
    sys.stdout.flush()
    os._exit(0)
