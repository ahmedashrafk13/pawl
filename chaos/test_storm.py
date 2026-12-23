"""Everything at once, at random, under load."""

from __future__ import annotations

import os
import random
import time

import psutil
import psycopg
import pytest

from chaos import harness

SEED = int(os.environ.get("CHAOS_SEED", random.randrange(10**6)))
RUNS = int(os.environ.get("CHAOS_RUNS", "25"))
SECONDS = float(os.environ.get("CHAOS_SECONDS", "15"))


def test_random_kills_and_severed_connections(cluster, record_property):
    print(f"CHAOS_SEED={SEED}")
    rng = random.Random(SEED)
    c = cluster(planes=2, workers=3, linger=1.5)
    kills = cuts = 0
    until = time.monotonic() + SECONDS
    while time.monotonic() < until or len(c.expected) < RUNS:
        if len(c.expected) < RUNS:
            c.start(amount=rng.randint(1, 100))
        roll = rng.random()
        if roll < 0.5:
            rng.choice(c.workers).kill()
            kills += 1
        elif roll < 0.7:
            rng.choice(c.planes).kill()
            kills += 1
        elif roll < 0.85:
            with psycopg.connect(c.admin, autocommit=True) as conn:
                conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname LIKE 'chaos_%'")
            cuts += 1
        time.sleep(rng.uniform(0.1, 0.8))
    c.finish(timeout=120)
    attempts = c.attempts()
    print(f"{len(c.expected)} runs, {kills} kills, {cuts} connection cuts, step attempts: {attempts}")
    assert attempts.get("lost", 0) >= 5, "the storm was too mild to prove anything"


def test_postgres_crash_and_wal_recovery(cluster):
    c = cluster(planes=1, workers=2, linger=1.5)
    # Creating databases writes thousands of files. Flush those, so that what is
    # recovered below is the runs, not the set-up.
    with psycopg.connect(c.admin, autocommit=True) as conn:
        conn.execute("CHECKPOINT")
    for _ in range(2):
        for _ in range(4):
            c.start()
        harness.postgres("crash")
        time.sleep(0.5)
        harness.postgres("start")
    c.finish()


def test_frozen_worker_wakes_up_after_being_replaced(cluster):
    """A long GC pause, a laptop lid, a live migration: the worker never died, it
    just missed its lease. When it thaws it still believes it owns the step."""
    c = cluster(workers=2, linger=1.5)
    for _ in range(5):
        c.start()
        c.start()
        family = busy_worker(c)
        for p in family:
            p.suspend()
        time.sleep(3.5)  # longer than every lease
        for p in family:
            p.resume()
    c.finish()
    assert c.attempts().get("lost", 0) >= 5, "it was not frozen in the middle of a step"


def busy_worker(c):
    """Waits until a worker is in the middle of a step. Returns its processes."""
    deadline = time.monotonic() + 30
    with psycopg.connect(c.dsn, autocommit=True) as conn:
        while time.monotonic() < deadline:
            # Held for a moment already, so it has acted and not yet reported.
            busy = conn.execute(
                "SELECT worker FROM step_attempts WHERE ended_at IS NULL AND started_at < now() - interval '150 ms'"
            ).fetchall()
            for worker in c.workers:
                process = psutil.Process(worker.child.pid)
                family = [process, *process.children(recursive=True)]
                if any(f"-{p.pid}-" in name for p in family for (name,) in busy):
                    return family
            time.sleep(0.02)
    raise AssertionError("no worker ever got busy")


@pytest.mark.parametrize("point", ["step.executed"])
def test_control_group_a_naive_tool_does_run_twice(point, cluster):
    """The suite can only be trusted if it notices when the guarantee is absent."""
    c = cluster()
    c.workers[0].rearm(point)
    run = c.insist(lambda x: x.start("chaos.naive_flow", "ref-1"))
    c.insist(lambda x: x.result(run, timeout=60))
    assert c.outside.naive["ref-1"] == 2
