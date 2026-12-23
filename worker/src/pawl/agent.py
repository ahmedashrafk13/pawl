"""A durable tool-using agent.

The loop is ordinary workflow code. Each model turn and each tool call is a step,
so a crash anywhere resumes at the last finished one, and each tool keeps the
delivery guarantee it declared.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from pydantic import ValidationError

from .context import Context
from .errors import PawlError, StepError
from .models import generate
from .registry import StepDef
from .serde import dumps

_TOOL_NAME = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")


class AgentStopped(PawlError):
    """The model refused, ran out of tokens, or used up its turns."""


@dataclass(frozen=True)
class Agent:
    model: str
    system: str
    tools: Sequence[StepDef]
    #: Decides whether a tool call needs a person. Return a reason to ask, or None.
    #: Runs in the workflow, so it must be deterministic.
    approval: Callable[[str, dict[str, Any]], str | None] = field(default=lambda name, args: None)
    max_turns: int = 20
    effort: str = "medium"

    def __post_init__(self) -> None:
        for tool in self.tools:
            if not _TOOL_NAME.match(tool.name):
                raise ValueError(f"{tool.name!r} is not a valid tool name for a model")

    async def run(self, ctx: Context, prompt: str) -> str:
        messages: list[dict[str, Any]] = [{"role": "user", "content": prompt}]
        schemas = [tool.tool_schema() for tool in self.tools]
        for _ in range(self.max_turns):
            reply = await ctx.step(
                generate, model=self.model, system=self.system, messages=messages, tools=schemas, effort=self.effort
            )
            messages.append({"role": "assistant", "content": reply["content"]})
            if reply["stop_reason"] == "end_turn":
                return "".join(block["text"] for block in reply["content"] if block["type"] == "text")
            if reply["stop_reason"] != "tool_use":
                raise AgentStopped(f"model stopped with {reply['stop_reason']!r}")
            calls = [block for block in reply["content"] if block["type"] == "tool_use"]
            # All results go back in one message, in the order they were asked for.
            results = await asyncio.gather(*(self._call(ctx, call) for call in calls))
            messages.append({"role": "user", "content": results})
        raise AgentStopped(f"no answer after {self.max_turns} turns")

    async def _call(self, ctx: Context, call: dict[str, Any]) -> dict[str, Any]:
        def result(content: str, *, error: bool = False) -> dict[str, Any]:
            block = {"type": "tool_result", "tool_use_id": call["id"], "content": content}
            return {**block, "is_error": True} if error else block

        tool = next((t for t in self.tools if t.name == call["name"]), None)
        if tool is None:
            return result(f"unknown tool {call['name']!r}", error=True)
        args = call["input"]
        try:
            tool.validate(args)
        except ValidationError as exc:
            return result(f"invalid arguments: {exc}", error=True)

        if reason := self.approval(tool.name, args):
            answer = await ctx.interrupt(
                {"question": reason, "tool": tool.name, "args": args, "options": ["approve", "deny"]}
            )
            # Only an explicit yes counts. Anything else is a no.
            if not (isinstance(answer, dict) and answer.get("action") == "approve"):
                note = answer.get("note") if isinstance(answer, dict) else None
                return result(f"A human reviewer denied this call. {note or ''}".strip(), error=True)
        try:
            return result(dumps(await ctx.step(tool, **args)))
        except StepError as exc:
            return result(f"{exc.type}: {exc.message}", error=True)
