"""What durability costs. Starts its own processes against the dev database.

    python scripts/dev_db.py start && python -m bench.bench

Reports, for a no-op step, the overhead the runtime adds: every step is several
committed transactions, so this is mostly a measurement of your disk's fsync.
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import psycopg

from pawl import Client, Context, StepContext, step, workflow
from pawl.replay import WorkflowRun

ROOT = Path(__file__).resolve().parent.parent
ADMIN = os.environ.get("DATABASE_URL", "postgres://postgres@127.0.0.1:5544/pawl")
PORT = 7190


@step("bench.noop", effect="none")
async def noop(ctx: StepContext, i: int) -> int:
    return i


@workflow("bench.chain")
async def chain(ctx: Context, n: int) -> int:
    for i in range(n):
        await ctx.step(noop, i=i)
    return n


@workflow("bench.fan")
async def fan(ctx: Context, n: int) -> int:
    return len(await asyncio.gather(*(ctx.step(noop, i=i) for i in range(n))))


def chain_history(steps: int) -> list[dict]:
    """The history of a finished chain, built directly."""
    events: list[dict] = []
    clock = datetime(2026, 1, 1, tzinfo=UTC)

    def add(type: str, cmd_id: int | None, data: dict, payload: str | None) -> None:
        ts = (clock + timedelta(milliseconds=len(events))).isoformat()
        events.append(
            {"seq": len(events) + 1, "type": type, "cmd_id": cmd_id, "data": data, "payload": payload, "ts": ts}
        )

    add("RunStarted", None, {"workflow": "bench.chain", "seed": "x"}, str(steps + 1))
    for i in range(steps):
        add("StepScheduled", i + 1, {"name": "bench.noop"}, f'{{"i":{i}}}')
        add("StepCompleted", i + 1, {"attempts": 1}, str(i))
    return events


def percentile(values: list[float], q: float) -> float:
    return sorted(values)[min(len(values) - 1, int(len(values) * q))]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--chain", type=int, default=100, help="sequential steps in one run")
    parser.add_argument("--runs", type=int, default=40, help="concurrent runs of 10 steps")
    args = parser.parse_args()

    base = ADMIN.rsplit("/", 1)[0]
    with psycopg.connect(ADMIN, autocommit=True) as conn:
        conn.execute("DROP DATABASE IF EXISTS pawl_bench WITH (FORCE)")
        conn.execute("CREATE DATABASE pawl_bench")
    env = {**os.environ, "DATABASE_URL": f"{base}/pawl_bench", "PAWL_PORT": str(PORT), "PYTHONPATH": str(ROOT)}
    url = f"http://127.0.0.1:{PORT}"
    processes = [
        subprocess.Popen(["node", str(ROOT / "control-plane/src/main.ts")], env=env, stdout=subprocess.DEVNULL)
    ]
    try:
        while True:
            try:
                httpx.get(f"{url}/healthz")
                break
            except httpx.TransportError:
                time.sleep(0.1)
        processes += [
            subprocess.Popen(
                [sys.executable, "-m", "pawl.cli", "--url", url, "worker", "bench.bench"],
                env=env,
                stderr=subprocess.DEVNULL,
            )
            for _ in range(args.workers)
        ]
        client = Client(url)
        client.result(client.start(fan, 20), timeout=120)  # everyone is up and connected

        run = client.start(chain, args.chain)
        client.result(run, timeout=300)
        times = [
            datetime.fromisoformat(e["ts"]).timestamp() for e in client.history(run) if e["type"] == "StepCompleted"
        ]
        gaps = [(b - a) * 1000 for a, b in itertools.pairwise(times)]

        started = time.perf_counter()
        for run in [client.start(chain, 10) for _ in range(args.runs)]:
            client.result(run, timeout=300)
        throughput = args.runs * 10 / (time.perf_counter() - started)
    finally:
        for process in processes:
            process.kill()
            process.wait()

    replays = {}
    for size in (100, 1000, 5000):
        history = chain_history(size)
        samples = []
        for _ in range(3):
            began = time.perf_counter()
            WorkflowRun("bench", chain).feed(history)
            samples.append((time.perf_counter() - began) * 1000)
        replays[f"{size} steps"] = round(statistics.median(samples), 1)

    report = {
        "machine": f"{platform.system()} {platform.release()}, {os.cpu_count()} threads",
        "python": platform.python_version(),
        "step_round_trip_ms": {"p50": round(statistics.median(gaps), 1), "p95": round(percentile(gaps, 0.95), 1)},
        "steps_per_second": round(throughput, 1),
        "full_replay_ms": replays,
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
