"""Crash at every interesting instruction, one at a time.

For each point: arm it, run the gauntlet workflow into it, let the supervisor
restart the dead process, and demand the exact result and exactly-once effects.
Random killing (see test_storm) rarely lands between two adjacent lines. These do.
"""

from __future__ import annotations

import time

import pytest

PLANE = [
    f"{operation}.{side}"
    for operation in (
        "run.start", "run.signal", "task.claim", "task.complete", "task.complete@4", "step.claim", "step.claim@3",
        "step.complete", "step.complete@3", "timer.fire", "outbox.deliver", "interrupt.resolve",
    )
    for side in ("before_commit", "after_commit")
]  # fmt: skip
# "op@4.before_commit" reads better in a list; the fault syntax wants the count last.
PLANE = [f"{p.split('@')[0]}.{p.rsplit('.', 1)[1]}@{p.split('@')[1].split('.')[0]}" if "@" in p else p for p in PLANE]
WORKER = [
    "task.claimed", "task.executed", "task.executed@3", "task.reported", "task.reported@3",
    "step.claimed", "step.claimed@3", "step.executed", "step.executed@2", "step.executed@3",
    "step.reported", "step.reported@3", "effect.before_commit", "effect.after_commit",
]  # fmt: skip


@pytest.mark.parametrize("point", [f"plane:{p}" for p in PLANE] + [f"worker:{p}" for p in WORKER])
def test_recovers_from_a_crash_at(point, shared):
    where, fault = point.split(":")
    process = (shared.planes if where == "plane" else shared.workers)[0]
    before, seen = process.restarts, process.log.read_bytes().count(b"[fault]")
    process.rearm(fault)
    while process.restarts == before:
        time.sleep(0.05)
    shared.wait_until_up()
    shared.start()
    shared.finish()
    assert process.log.read_bytes().count(b"[fault]") == seen + 1, "the crash point was never reached"
