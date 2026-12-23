"""Run a private Postgres for development and tests. No Docker, no admin rights.

    python scripts/dev_db.py start | stop | status

Looks for the Postgres binaries on PATH, then in $PAWL_PG_BIN. The cluster lives
in .pgdata/ and listens on 127.0.0.1:5544 only.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = Path(os.environ.get("PAWL_PG_DATA", ROOT / ".pgdata"))
PORT = os.environ.get("PAWL_PG_PORT", "5544")


def tool(name: str) -> str:
    candidates = [
        os.environ.get("PAWL_PG_BIN"),
        *map(str, sorted(Path("/usr/lib/postgresql").glob("*/bin"))[-1:]),
        str(Path(os.environ.get("LOCALAPPDATA", "")) / "pg176/pgsql/bin"),
    ]
    for directory in filter(None, candidates):
        if found := shutil.which(name, path=directory):
            return found
    if found := shutil.which(name):
        return found
    sys.exit(f"{name} not found: install PostgreSQL 15+ or set PAWL_PG_BIN")


def ready() -> bool:
    return subprocess.run([tool("pg_isready"), "-h", "127.0.0.1", "-p", PORT], capture_output=True).returncode == 0


def start() -> None:
    if not (DATA / "PG_VERSION").exists():
        subprocess.run(
            [tool("initdb"), "-D", str(DATA), "-U", "postgres", "-A", "trust", "-E", "UTF8", "--locale=C"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    if not ready():
        # Small buffers: this is a dev box. Durability settings stay at their
        # defaults, because the crash tests rely on them.
        options = f"-p {PORT} -c listen_addresses=127.0.0.1 -c shared_buffers=32MB -c max_connections=60"
        if os.name != "nt":
            options += f" -k {DATA.resolve()}"
        with open(DATA / "server.log", "ab") as log:
            flags = 0x00000008 | 0x00000200 if os.name == "nt" else 0  # detached, own group
            subprocess.Popen(
                [tool("pg_ctl"), "-D", str(DATA), "-o", options, "start"],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                creationflags=flags,
            )
        deadline = time.monotonic() + 180  # crash recovery on a busy disk is slow
        while not ready():
            if time.monotonic() > deadline:
                sys.exit(f"postgres did not start; see {DATA / 'server.log'}")
            time.sleep(0.2)
    psql = [tool("psql"), "-h", "127.0.0.1", "-p", PORT, "-U", "postgres", "-tAc"]
    exists = subprocess.run([*psql, "SELECT 1 FROM pg_database WHERE datname='pawl'"], capture_output=True, text=True)
    if exists.stdout.strip() != "1":
        subprocess.run([*psql, "CREATE DATABASE pawl"], check=True, stdout=subprocess.DEVNULL)
    print(f"postgres://postgres@127.0.0.1:{PORT}/pawl")


def stop(mode: str = "fast") -> None:
    subprocess.run([tool("pg_ctl"), "-D", str(DATA), "-m", mode, "stop"], check=False, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "start"
    {"start": start, "stop": stop, "status": lambda: print("up" if ready() else "down")}[command]()
