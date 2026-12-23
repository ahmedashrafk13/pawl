"""The worker's side of the protocol, against a scripted control plane."""

import asyncio
import contextlib
import json

import httpx
import pytest
from fakes import FakeServer

from pawl import StepContext, step, workflow
from pawl.replay import WorkflowRun
from pawl.worker import LeaseLost, Worker


@step("wt.add", effect="none")
def add(ctx, a, b):
    return a + b


@workflow("wt.sum")
async def total(ctx, n):
    value = 0
    for i in range(n):
        value = await ctx.step(add, a=value, b=i)
    return value


def finished_run(n):
    server = FakeServer(total, n)
    server.advance()
    while not server.closed:
        pending = server.events[-1]
        args = json.loads(pending["payload"])
        server.add("StepCompleted", pending["cmd_id"], payload=args["a"] + args["b"])
        server.advance()
    return server.events


def deliver(handler, events, from_seq, cached=None):
    """Hands the worker one workflow task whose events start after ``from_seq``."""

    async def main():
        worker = Worker("http://one,http://two", workflows=[total], steps=[add])
        worker._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        if cached:
            worker._cache["r"] = cached
        task = {"token": "t", "run_id": "r", "workflow": "wt.sum", "from_seq": from_seq}
        await worker._run_task({**task, "events": [e for e in events if e["seq"] > from_seq]})

    asyncio.run(main())


def test_fetching_history_survives_a_dropped_connection():
    events, asked, completed = finished_run(3), [], []

    def handler(request):
        if request.method == "GET":
            asked.append(request.url.host)
            if len(asked) == 1:
                raise httpx.ReadError("connection reset")
            return httpx.Response(200, json={"events": events})
        completed.append(json.loads(request.content)["commands"])
        return httpx.Response(200, json={"outcome": "applied"})

    # The server believes this worker has the first five events. It has none.
    deliver(handler, events, from_seq=5)
    assert asked == ["one", "two"], "it asked the other control plane"
    ((closing,),) = completed
    assert (closing["type"], closing["payload"]) == ("complete", "3")


def test_a_cached_run_that_is_ahead_skips_what_it_has_seen():
    events, requests = finished_run(3), []

    def handler(request):
        requests.append(request.method)
        return httpx.Response(200, json={"outcome": "applied"})

    ahead = WorkflowRun("r", total)
    ahead.feed(events[:5])
    deliver(handler, events, from_seq=3, cached=ahead)
    assert requests == ["POST"], "no need to fetch the whole history again"
    assert ahead.applied_seq == len(events)


sent = []


def was_sent(ctx):
    return "found"


@step("wt.email", effect="at_most_once", reconcile=was_sent)
def email(ctx):
    sent.append(ctx.attempt)


@pytest.mark.parametrize(
    ("answer", "reports"),
    [
        (httpx.Response(200, json={}), ["heartbeat", "complete"]),
        # Frozen between being given the step and starting it.
        (httpx.Response(409, json={"error": "stale_lease"}), ["heartbeat", "fail"]),
        (httpx.Response(409, json={"error": "cancelled"}), ["heartbeat"]),
    ],
)
def test_an_unrepeatable_step_confirms_its_lease_before_acting(answer, reports):
    seen = []
    sent.clear()

    def handler(request):
        seen.append(request.url.path.rsplit("/", 1)[1])
        return answer if seen[-1] == "heartbeat" else httpx.Response(200, json={})

    async def main():
        worker = Worker("http://one", workflows=[], steps=[email])
        worker._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        lease = {"token": "t", "run_id": "r", "cmd_id": 1, "name": "wt.email", "attempt": 1, "mode": "execute"}
        times = {"lease_ms": 60_000, "timeout_ms": 60_000, "expires_in_ms": 60_000}
        with contextlib.suppress(LeaseLost):
            await worker._run_step(
                {**lease, **times, "effect": "at_most_once", "input": "{}", "idempotency_key": "r:1"}
            )

    asyncio.run(main())
    assert seen == reports
    assert sent == ([1] if "complete" in reports else [])


def test_an_expired_lease_stops_the_action_but_never_speaks_for_a_probe():
    """A probe that said "not executed" here would get the email sent twice."""
    sent.clear()

    async def call(mode):
        worker = Worker("http://one", workflows=[], steps=[email])
        ctx = StepContext(run_id="r", step_id=1, name="wt.email", attempt=1, idempotency_key="r:1")
        return await worker._call(email, ctx, {"input": "{}", "effect": "at_most_once", "mode": mode}, expires=0.0)

    outcome, body = asyncio.run(call("execute"))
    assert (outcome, body["error"]["type"], body["error"]["retryable"], sent) == ("fail", "NotExecuted", True, [])
    assert asyncio.run(call("reconcile")) == ("complete", {"result": '"found"'})
