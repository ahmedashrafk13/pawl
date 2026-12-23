"""Graph and agent layers, driven through the fake server from test_replay."""

import json
import operator

import pytest

from pawl import replay, step, workflow
from pawl.agent import Agent
from pawl.graph import END, START, StateGraph

from .test_replay import FakeServer


@step("pay", effect="transactional")
def pay(ctx, cents: int):
    """Pay."""


def reply(*blocks, stop="tool_use"):
    return {"content": list(blocks), "stop_reason": stop, "model": "m", "usage": {}}


def use(id, name, **input):
    return {"type": "tool_use", "id": id, "name": name, "input": input}


def agent_server(name, **kwargs):
    agent = Agent(model="m", system="s", tools=[pay], **kwargs)

    @workflow(name)
    async def wf(ctx, input):
        return await agent.run(ctx, "hi")

    server = FakeServer(wf)
    server.advance()
    return server, wf


def test_agent_answers_every_call_in_one_message_and_in_order():
    s, wf = agent_server("a.order")
    s.add("StepCompleted", 1, payload=reply(use("x", "pay", cents=1), use("y", "nope"), use("z", "pay", cents="many")))
    (tool,) = s.advance()  # only the valid call becomes a step
    assert tool["name"] == "pay"
    s.add("StepCompleted", 2, payload={"ok": 1})
    (turn,) = s.advance()
    results = json.loads(turn["input"])["messages"][-1]["content"]
    assert [(r["tool_use_id"], r.get("is_error", False)) for r in results] == [("x", False), ("y", True), ("z", True)]
    s.add("StepCompleted", 3, payload=reply({"type": "text", "text": "done"}, stop="end_turn"))
    s.advance()
    assert json.loads(s.closed["payload"]) == "done"
    replay(s.events, wf)


@pytest.mark.parametrize(
    "answer, runs", [({"action": "approve"}, True), ({"action": "deny"}, False), (None, False), ("ok", False)]
)
def test_only_an_explicit_approval_runs_the_tool(answer, runs):
    s, _ = agent_server("a.approve", approval=lambda name, args: "sure?")
    s.add("StepCompleted", 1, payload=reply(use("x", "pay", cents=1)))
    assert [c["type"] for c in s.advance()] == ["interrupt"]
    s.add("InterruptResolved", 2, payload=answer)
    assert (s.advance()[0]["name"] == "pay") is runs


def test_agent_never_runs_tools_from_a_cut_off_reply():
    s, _ = agent_server("a.cut")
    s.add("StepCompleted", 1, payload=reply(use("x", "pay", cents=1), stop="max_tokens"))
    s.advance()
    assert s.closed["type"] == "fail" and "max_tokens" in s.closed["error"]["message"]


def make_graph(**kwargs):
    g = StateGraph(reducers={"log": operator.add}, **kwargs)

    @g.node("tick")
    async def tick(ctx, state):
        return {"n": state["n"] + 1, "log": [f"t{state['n']}"]}

    @g.node("a")
    async def a(ctx, state):
        return {"log": ["a"]}

    @g.node("b")
    async def b(ctx, state):
        return {"log": ["b"]}

    g.edge(START, "tick")
    g.route("tick", lambda s: "tick" if s["n"] < 5 else ["a", "b"])
    g.edge("a", END)
    g.edge("b", END)
    return g


def test_graph_loops_fans_out_and_checkpoints():
    g = make_graph()

    @workflow("g.loop")
    async def wf(ctx, input):
        return await g.run(ctx, input)

    s = FakeServer(wf, {"n": 0})
    commands = s.advance()
    assert [c["type"] for c in commands] == ["checkpoint"] * 6 + ["complete"]
    assert json.loads(commands[-1]["payload"]) == {"n": 5, "log": ["t0", "t1", "t2", "t3", "t4", "a", "b"]}


def test_graph_compaction_gives_the_same_answer():
    g = make_graph(compact_after=2)

    @workflow("g.compact")
    async def wf(ctx, input):
        return await g.run(ctx, input)

    input, hops = {"n": 0}, 0
    while True:
        s = FakeServer(wf, input)
        s.advance()
        if s.closed["type"] == "complete":
            break
        input, hops = json.loads(s.closed["input"]), hops + 1
    assert hops == 2
    assert json.loads(s.closed["payload"]) == {"n": 5, "log": ["t0", "t1", "t2", "t3", "t4", "a", "b"]}


def test_conflicting_parallel_writes_need_a_reducer():
    g = StateGraph()

    @g.node("a")
    async def a(ctx, state):
        return {"x": 1}

    @g.node("b")
    async def b(ctx, state):
        return {"x": 2}

    for name in "ab":
        g.edge(START, name)
        g.edge(name, END)

    @workflow("g.conflict")
    async def wf(ctx, input):
        return await g.run(ctx, input)

    s = FakeServer(wf, {})
    s.advance()
    assert s.closed["type"] == "fail" and "reducer" in s.closed["error"]["message"]
