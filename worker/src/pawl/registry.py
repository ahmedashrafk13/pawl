"""The ``@workflow`` and ``@step`` decorators."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, get_type_hints

from pydantic import BaseModel, ConfigDict, create_model

if TYPE_CHECKING:
    from .context import Context

Effect = Literal["none", "idempotent", "transactional", "at_most_once"]


@dataclass(frozen=True)
class Retry:
    max_attempts: int = 5
    backoff_ms: int = 500
    factor: float = 2.0
    max_backoff_ms: int = 30_000


@dataclass(frozen=True)
class WorkflowDef:
    name: str
    fn: Callable[[Context, Any], Awaitable[Any]]


@dataclass(frozen=True)
class StepDef:
    name: str
    fn: Callable[..., Any]
    effect: Effect
    params: type[BaseModel]
    description: str = ""
    retry: Retry = Retry()
    lease_ms: int = 10_000
    timeout_ms: int = 300_000
    queue: str | None = None
    reconcile: Callable[..., Any] | None = None

    def validate(self, args: dict[str, Any]) -> dict[str, Any]:
        """Checks arguments against the signature. Raises pydantic.ValidationError."""
        parsed = self.params.model_validate(args)
        return {name: getattr(parsed, name) for name in type(parsed).model_fields}

    def tool_schema(self) -> dict[str, Any]:
        """This step, described as a tool for a language model."""
        schema = self.params.model_json_schema()
        schema.pop("title", None)
        for prop in schema.get("properties", {}).values():
            prop.pop("title", None)
        return {"name": self.name, "description": self.description, "input_schema": schema}


WORKFLOWS: dict[str, WorkflowDef] = {}
STEPS: dict[str, StepDef] = {}


def workflow(name: str) -> Callable[[Callable[..., Awaitable[Any]]], WorkflowDef]:
    """Registers ``async def fn(ctx, input)`` as a durable workflow.

    The body is replayed from history, so it must be deterministic: do I/O in
    steps, and take time and randomness from ``ctx``.
    """

    def register(fn: Callable[..., Awaitable[Any]]) -> WorkflowDef:
        if not inspect.iscoroutinefunction(fn):
            raise TypeError(f"workflow {name!r} must be an async function")
        WORKFLOWS[name] = WorkflowDef(name, fn)
        return WORKFLOWS[name]

    return register


def step(
    name: str,
    *,
    effect: Effect,
    retry: Retry | None = None,
    lease_ms: int = 10_000,
    timeout_ms: int = 300_000,
    queue: str | None = None,
    reconcile: Callable[..., Any] | None = None,
) -> Callable[[Callable[..., Any]], StepDef]:
    """Registers ``fn(ctx, **args)`` as a step: the only place side effects belong.

    ``effect`` has no default on purpose. It decides what the engine may do when a
    worker dies halfway through, and only the author knows the right answer:

    ``none``
        Reads and pure computation. Re-run freely.
    ``idempotent``
        The remote side deduplicates on ``ctx.idempotency_key``. Re-run with the same key.
    ``transactional``
        Writes go through ``ctx.tx``. They commit together with a dedupe record.
    ``at_most_once``
        Cannot be deduplicated. Never re-run blindly: ask ``reconcile``, or a human.
    """

    def register(fn: Callable[..., Any]) -> StepDef:
        signature = inspect.signature(fn)
        parameters = list(signature.parameters.values())
        if not parameters or parameters[0].name != "ctx":
            raise TypeError(f"step {name!r} must take `ctx` as its first parameter")
        if effect == "transactional" and inspect.iscoroutinefunction(fn):
            raise TypeError(f"transactional step {name!r} must be a plain function; it runs in a thread")
        if reconcile is not None and effect != "at_most_once":
            raise TypeError(f"step {name!r}: reconcile only applies to effect='at_most_once'")
        hints = get_type_hints(fn)
        fields: dict[str, Any] = {
            p.name: (hints.get(p.name, Any), ... if p.default is inspect.Parameter.empty else p.default)
            for p in parameters[1:]
        }
        model = create_model(name.replace(".", "_"), __config__=ConfigDict(extra="forbid"), **fields)
        STEPS[name] = StepDef(
            name=name,
            fn=fn,
            effect=effect,
            params=model,
            description=inspect.getdoc(fn) or "",
            retry=retry or Retry(),
            lease_ms=lease_ms,
            timeout_ms=timeout_ms,
            queue=queue,
            reconcile=reconcile,
        )
        return STEPS[name]

    return register
