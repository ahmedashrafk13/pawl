"""The replay engine on its own: no server, no worker, just events in, commands out."""

import asyncio
import json
from datetime import timedelta

import pytest
from fakes import T0, FakeServer
from hypothesis import given, settings
from hypothesis import strategies as st

from pawl import ChildError, NonDeterminismError, StepError, replay, step, workflow
from pawl.replay import COMMAND_EVENTS, WorkflowRun


@step("t.echo", effect="none")
def echo(ctx, value):
    return value


def result_of(command):
    assert command["type"] == "complete", command
    return json.loads(command["payload"])


def test_gather_schedules_in_parallel_and_keeps_order():
    @workflow("t.gather")
    async def wf(ctx, input):
        return await asyncio.gather(*(ctx.step(echo, value=i) for i in range(3)))

    s = FakeServer(wf)
    assert [c["name"] for c in s.advance()] == ["t.echo"] * 3
    for cmd in (3, 1, 2):
        s.add("StepCompleted", cmd, payload=cmd * 10)
    s.advance()
    assert result_of(s.closed) == [10, 20, 30]


def test_sleep_is_a_timer_and_time_comes_from_history():
    @workflow("t.sleep")
    async def wf(ctx, input):
        before = ctx.now()
        await asyncio.sleep(60)
        return [before.isoformat(), ctx.now().isoformat()]

    s = FakeServer(wf)
    (timer,) = s.advance()
    assert timer["type"] == "timer" and timer["fire_at"] == (T0 + timedelta(seconds=61)).timestamp() * 1000
    s.add("TimerFired", 1)
    s.advance()
    assert result_of(s.closed) == [e["ts"] for e in (s.events[0], s.events[2])]


def test_timeout_withdraws_the_step_it_guards():
    @workflow("t.timeout")
    async def wf(ctx, input):
        try:
            async with asyncio.timeout(5):
                return await ctx.step(echo, value=1)
        except TimeoutError:
            return "gave up"

    s = FakeServer(wf)
    assert [c["type"] for c in s.advance()] == ["timer", "step"]
    s.add("TimerFired", 1)
    assert [c["type"] for c in s.advance()] == ["cancel", "complete"]
    assert s.events[-1]["data"]["target"] == 2


def test_finishing_in_time_withdraws_the_timer():
    @workflow("t.intime")
    async def wf(ctx, input):
        async with asyncio.timeout(5):
            return await ctx.step(echo, value=1)

    s = FakeServer(wf)
    s.advance()
    s.add("StepCompleted", 2, payload="ok")
    assert [c["type"] for c in s.advance()] == ["cancel", "complete"]


def test_step_and_child_failures_can_be_caught():
    @workflow("t.fail")
    async def wf(ctx, input):
        seen = []
        for call in (lambda: ctx.step(echo, value=1), lambda: ctx.child("other")):
            try:
                await call()
            except (StepError, ChildError) as exc:
                seen.append([type(exc).__name__, exc.type])
        return seen

    s = FakeServer(wf)
    s.advance()
    s.add("StepFailed", 1, {"attempts": 5, "error": {"type": "Boom", "message": "x"}})
    s.advance()
    s.add("ChildFailed", 2, {"child_run_id": "c", "status": "failed", "error": {"type": "Bad", "message": "y"}})
    s.advance()
    assert result_of(s.closed) == [["StepError", "Boom"], ["ChildError", "Bad"]]


def test_cancel_lets_the_workflow_compensate():
    @workflow("t.cancel")
    async def wf(ctx, input):
        try:
            await ctx.interrupt("sure?")
        except asyncio.CancelledError:
            await ctx.step(echo, value="undo")
            raise

    s = FakeServer(wf)
    s.advance()
    s.add("CancelRequested")
    assert [c["type"] for c in s.advance()] == ["cancel", "step"]
    s.add("StepCompleted", 3)
    s.advance()
    assert s.closed == {"type": "cancelled"}


def test_early_signals_are_buffered_and_survive_continue_as_new():
    @workflow("t.signals")
    async def wf(ctx, input):
        await ctx.step(echo, value=0)
        first = await ctx.signal("msg")
        ctx.continue_as_new({"first": first})

    s = FakeServer(wf)
    s.advance()
    s.add("SignalReceived", data={"name": "msg"}, payload="a")
    s.add("SignalReceived", data={"name": "msg"}, payload="b")
    s.add("StepCompleted", 1)
    s.advance()
    assert s.closed["type"] == "continue" and json.loads(s.closed["input"]) == {"first": "a"}
    assert s.closed["signals"] == [{"name": "msg", "payload": '"b"'}]


@pytest.mark.parametrize("swallow", [False, True])
def test_changed_code_is_detected_even_under_except_exception(swallow):
    @workflow("t.changed")
    async def old(ctx, input):
        await ctx.step(echo, value=1)
        await ctx.interrupt("?")

    s = FakeServer(old)
    s.advance()
    s.add("StepCompleted", 1)
    s.advance()

    @workflow("t.changed")
    async def new(ctx, input):
        await ctx.step(echo, value=1)
        try:
            await ctx.child("something-else")
        except Exception:
            if not swallow:
                raise

    with pytest.raises(NonDeterminismError, match="command 2: history has InterruptRaised"):
        replay(s.events, new)


def test_removed_command_is_detected():
    @workflow("t.removed")
    async def old(ctx, input):
        await ctx.step(echo, value=1)

    s = FakeServer(old)
    s.advance()

    @workflow("t.removed")
    async def new(ctx, input):
        await ctx.signal("never")

    with pytest.raises(NonDeterminismError, match="never issued it"):
        replay(s.events, new)


def test_strict_replay_also_compares_inputs():
    @workflow("t.strict")
    async def old(ctx, input):
        await ctx.step(echo, value=1)

    s = FakeServer(old)
    s.advance()

    @workflow("t.strict")
    async def new(ctx, input):
        await ctx.step(echo, value=2)

    replay(s.events, new, strict=False)
    with pytest.raises(NonDeterminismError):
        replay(s.events, new, strict=True)


def test_patched_keeps_old_runs_on_the_old_path():
    @workflow("t.patch")
    async def old(ctx, input):
        await ctx.step(echo, value="old")

    s = FakeServer(old)
    s.advance()

    @workflow("t.patch")
    async def new(ctx, input):
        if ctx.patched("better"):
            return await ctx.step(echo, value="new")
        return await ctx.step(echo, value="old")

    assert replay(s.events, new) == []
    fresh = FakeServer(new)
    assert [c["type"] for c in fresh.advance()] == ["patch", "step"]
    replay(fresh.events, new)


def test_blocking_io_is_refused():
    @workflow("t.io")
    async def wf(ctx, input):
        await asyncio.to_thread(print)

    s = FakeServer(wf)
    s.advance()
    assert s.closed["type"] == "fail" and "move this into a step" in s.closed["error"]["message"]


# -- property: how a history was delivered never changes what the code does ------


@workflow("t.fuzz")
async def fuzz(ctx, program):
    """Interprets a random little concurrent program."""
    trace = []

    async def interpret(node, path):
        kind, body = node
        if kind == "step":
            trace.append([path, await ctx.step(echo, value=path)])
        elif kind == "ask":
            trace.append([path, await ctx.interrupt(path)])
        elif kind == "sleep":
            await asyncio.sleep(1 + ctx.random.random())
            trace.append([path, ctx.now().isoformat()])
        elif kind == "race":
            try:
                async with asyncio.timeout(1):
                    await interpret(body, path + "r")
            except TimeoutError:
                trace.append([path, "timeout"])
        elif kind == "seq":
            for i, child in enumerate(body):
                await interpret(child, f"{path}.{i}")
        elif kind == "group":
            async with asyncio.TaskGroup() as group:
                for i, child in enumerate(body):
                    group.create_task(interpret(child, f"{path}|{i}"))

    await interpret(program, "")
    return trace


leaf = st.sampled_from([("step", None), ("ask", None), ("sleep", None)])
programs = st.recursive(
    leaf,
    lambda inner: st.one_of(
        st.tuples(st.just("seq"), st.lists(inner, max_size=3)),
        st.tuples(st.just("group"), st.lists(inner, max_size=3)),
        st.tuples(st.just("race"), inner),
    ),
    max_leaves=8,
)


@settings(max_examples=250, deadline=None)
@given(program=programs, data=st.data())
def test_replay_is_a_pure_function_of_history(program, data):
    server = FakeServer(fuzz, program)
    server.advance()
    while server.closed is None:
        settled = {e["cmd_id"] for e in server.events if e["type"] not in COMMAND_EVENTS}
        settled |= {e["data"]["target"] for e in server.events if e["type"] == "CommandCancelled"}
        open_commands = [
            e
            for e in server.events
            if e["type"] in COMMAND_EVENTS - {"CommandCancelled"} and e["cmd_id"] not in settled
        ]
        assert open_commands, "workflow is stuck"
        # Several outcomes may arrive before the worker looks again, in any order.
        for e in data.draw(st.permutations(open_commands))[: data.draw(st.integers(1, 3))]:
            if e["type"] == "StepScheduled" and data.draw(st.integers(0, 9)) == 0:
                server.add("StepFailed", e["cmd_id"], {"attempts": 1, "error": {"type": "E", "message": "m"}})
            else:
                outcome = {"StepScheduled": "StepCompleted", "TimerStarted": "TimerFired"}
                server.add(outcome.get(e["type"], "InterruptResolved"), e["cmd_id"], payload=e["cmd_id"])
        server.advance()

    # One pass over the whole history: every command matches, same ending.
    assert replay(server.events, fuzz) == [server.closed]
    # Delivered in arbitrary chunks, as after crashes at arbitrary points.
    chunked, rest = WorkflowRun("r", fuzz, strict=True), server.events
    issued = []
    while rest:
        size = data.draw(st.integers(1, len(rest)))
        issued = chunked.feed(rest[:size])
        rest = rest[size:]
    assert issued == [server.closed]
