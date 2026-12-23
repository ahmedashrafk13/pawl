"""One workflow that uses every feature that could go wrong."""

from __future__ import annotations

import asyncio
import json
import os
import random
import time
import urllib.request
from typing import Any

from pawl import Context, NotExecuted, Retry, StepContext, step, workflow

OUTSIDE = os.environ.get("CHAOS_OUTSIDE", "")
# Being killed costs an attempt, and here that happens all the time.
PATIENT = Retry(max_attempts=200, backoff_ms=50, max_backoff_ms=300)
LEASE = 2_500
LINGER = float(os.environ.get("CHAOS_LINGER", "0"))


def linger() -> None:
    """Stretches the moment between acting and reporting, where a crash hurts
    most. Otherwise a fast machine is through it before a random kill can land."""
    time.sleep(random.uniform(0, LINGER))


def call(path: str, body: dict[str, Any] | None = None) -> Any:
    data = None if body is None else json.dumps(body).encode()
    with urllib.request.urlopen(urllib.request.Request(OUTSIDE + path, data), timeout=10) as response:
        return json.load(response)


@step("chaos.charge", effect="idempotent", retry=PATIENT, lease_ms=LEASE)
def charge(ctx: StepContext, ref: str) -> str:
    call("/charge", {"key": ctx.idempotency_key, "ref": ref})
    linger()
    return "charged"


@step("chaos.credit", effect="transactional", retry=PATIENT, lease_ms=LEASE)
def credit(ctx: StepContext, ref: str, amount: int) -> int:
    linger()  # first, because the row lock on the balance makes everyone else wait
    ctx.tx.execute("INSERT INTO ledger (ref, amount) VALUES (%s, %s)", (ref, amount))
    row = ctx.tx.execute("UPDATE balance SET total = total + %s RETURNING total", (amount,)).fetchone()
    assert row is not None
    return amount


def was_sent(ctx: StepContext, ref: str) -> str:
    if call(f"/email/{ref}")["sent"]:
        return "sent"
    raise NotExecuted


@step("chaos.email", effect="at_most_once", retry=PATIENT, lease_ms=LEASE, reconcile=was_sent)
def email(ctx: StepContext, ref: str) -> str:
    call("/email", {"ref": ref, "attempt": ctx.attempt})
    linger()
    return "sent"


@step("chaos.naive", effect="none", retry=PATIENT, lease_ms=LEASE)
def naive(ctx: StepContext, ref: str) -> str:
    """The control group: a side effect falsely declared as having none."""
    call("/naive", {"ref": ref})
    return "done"


@workflow("chaos.notify")
async def notify(ctx: Context, ref: str) -> Any:
    return await ctx.step(email, ref=ref)


@workflow("chaos.gauntlet")
async def gauntlet(ctx: Context, input: dict[str, Any]) -> dict[str, Any]:
    ref = input["ref"]
    async with asyncio.timeout(3600):
        paid = await asyncio.gather(ctx.step(charge, ref=ref), ctx.step(credit, ref=ref, amount=input["amount"]))
    await asyncio.sleep(0.05)
    ctx.checkpoint("paid", {"ref": ref, "nonce": ctx.random.random()})
    mailed = await ctx.child(notify, ref)
    answer = await ctx.interrupt({"ref": ref})
    go = await ctx.signal("go")
    return {"ref": ref, "paid": paid, "mailed": mailed, "answer": answer, "go": go}


@workflow("chaos.naive_flow")
async def naive_flow(ctx: Context, ref: str) -> Any:
    return await ctx.step(naive, ref=ref)
