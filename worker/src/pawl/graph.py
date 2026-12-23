"""State graphs on top of durable workflows.

Nodes read a shared state and return updates to it. After every superstep the
merged state is recorded as a checkpoint, visible in the run's history and usable
as a fork point. Long loops restart themselves with a fresh history once in a
while, so replay stays cheap however long a graph runs.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from .context import Context

START, END = "__start__", "__end__"
State = dict[str, Any]
Node = Callable[[Context, State], Awaitable[Mapping[str, Any] | None]]
Router = Callable[[State], str | list[str]]
Reducer = Callable[[Any, Any], Any]
_RESUME = "__pawl_graph__"


class StateGraph:
    def __init__(self, reducers: Mapping[str, Reducer] | None = None, *, compact_after: int = 500) -> None:
        """``reducers`` say how to merge a key that parallel nodes both update.
        ``compact_after`` is the number of commands after which to start a fresh history."""
        self.reducers = dict(reducers or {})
        self.compact_after = compact_after
        self._nodes: dict[str, Node] = {}
        self._edges: dict[str, list[str]] = {}
        self._routers: dict[str, Router] = {}

    def node(self, name: str) -> Callable[[Node], Node]:
        def register(fn: Node) -> Node:
            if name in (START, END) or name in self._nodes:
                raise ValueError(f"node name {name!r} is taken")
            self._nodes[name] = fn
            return fn

        return register

    def edge(self, source: str, target: str) -> None:
        self._edges.setdefault(source, []).append(target)

    def route(self, source: str, router: Router) -> None:
        """Chooses the next node, or nodes, from the state. Must be deterministic."""
        self._routers[source] = router

    def _after(self, source: str, state: State) -> list[str]:
        targets = list(self._edges.get(source, []))
        if router := self._routers.get(source):
            chosen = router(state)
            targets += [chosen] if isinstance(chosen, str) else chosen
        if not targets:
            raise ValueError(f"node {source!r} has no way out; add an edge to END")
        for target in targets:
            if target != END and target not in self._nodes:
                raise ValueError(f"edge from {source!r} to unknown node {target!r}")
        return targets

    async def run(self, ctx: Context, input: State) -> State:
        """Runs to END. Call it directly from a workflow that passes its own input."""
        if _RESUME in input:
            saved = input[_RESUME]
            state = dict(saved["state"])
            frontier, superstep = saved["next"], saved["superstep"]
        else:
            state, superstep = dict(input), 0
            frontier = [n for n in self._after(START, state) if n != END]
        while frontier:
            updates = await asyncio.gather(*(self._nodes[name](ctx, dict(state)) for name in frontier))
            state = self._merge(state, frontier, updates)
            following = dict.fromkeys(n for name in frontier for n in self._after(name, state) if n != END)
            superstep += 1
            ctx.checkpoint(f"superstep {superstep}", {"state": state, "ran": frontier, "next": list(following)})
            frontier = list(following)
            if frontier and ctx.command_count >= self.compact_after:
                ctx.continue_as_new({_RESUME: {"state": state, "next": frontier, "superstep": superstep}})
        return state

    def _merge(self, state: State, names: list[str], updates: list[Mapping[str, Any] | None]) -> State:
        merged, writer = dict(state), dict[str, str]()
        for name, update in zip(names, updates, strict=True):
            for key, value in (update or {}).items():
                if key in self.reducers:
                    merged[key] = self.reducers[key](merged[key], value) if key in merged else value
                elif key in writer:
                    raise ValueError(f"nodes {writer[key]!r} and {name!r} both set {key!r}; give it a reducer")
                else:
                    merged[key] = value
                writer.setdefault(key, name)
        return merged
