"""What workflow code and step code get to work with."""

from __future__ import annotations

import asyncio
import random
import threading
import uuid
from collections.abc import Awaitable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, NoReturn

from .errors import ContinueAsNew
from .registry import STEPS, StepDef, WorkflowDef
from .serde import dumps

if TYPE_CHECKING:
    import psycopg

    from .replay import WorkflowRun


class Context:
    """The workflow's view of the world. Everything here is safe to replay."""

    def __init__(self, run: WorkflowRun, seed: str) -> None:
        self._run = run
        #: Seeded per run. Use instead of the ``random`` module.
        self.random = random.Random(seed)

    @property
    def run_id(self) -> str:
        return self._run.run_id

    def now(self) -> datetime:
        """Time of the event being handled. Use instead of ``datetime.now()``."""
        return datetime.fromtimestamp(self._run.loop.now, UTC)

    def uuid4(self) -> uuid.UUID:
        return uuid.UUID(int=self.random.getrandbits(128), version=4)

    def step(self, target: StepDef | str, /, **args: Any) -> Awaitable[Any]:
        """Schedules a step and returns its future.

        The step is scheduled by the call, not by the await, so
        ``asyncio.gather(ctx.step(a), ctx.step(b))`` runs both in parallel.
        Raises StepError when the step has failed for good.
        """
        definition = STEPS[target] if isinstance(target, str) else target
        retry = definition.retry
        return self._run.issue(
            {
                "type": "step",
                "name": definition.name,
                "queue": definition.queue,
                "input": dumps(args),
                "effect": definition.effect,
                "reconcilable": definition.reconcile is not None,
                "max_attempts": retry.max_attempts,
                "backoff_ms": retry.backoff_ms,
                "backoff_factor": retry.factor,
                "backoff_max_ms": retry.max_backoff_ms,
                "lease_ms": definition.lease_ms,
                "timeout_ms": definition.timeout_ms,
            }
        )

    def child(self, target: WorkflowDef | str, input: Any = None, *, queue: str | None = None) -> Awaitable[Any]:
        """Starts another workflow and returns a future for its result."""
        name = target if isinstance(target, str) else target.name
        return self._run.issue({"type": "child", "workflow": name, "queue": queue, "input": dumps(input)})

    def interrupt(self, payload: Any) -> Awaitable[Any]:
        """Pauses for a human. Resolves to whatever they answer, days later if need be."""
        return self._run.issue({"type": "interrupt", "payload": dumps(payload)})

    def signal(self, name: str) -> Awaitable[Any]:
        """The next signal with this name. Signals sent early are kept."""
        return self._run.next_signal(name)

    async def sleep(self, seconds: float) -> None:
        """Durable sleep. The same thing as ``asyncio.sleep`` here."""
        await asyncio.sleep(seconds)

    def checkpoint(self, label: str, state: Any) -> None:
        """Records named state in the history, for people to inspect and fork from."""
        self._run.emit({"type": "checkpoint", "label": label, "payload": dumps(state)})

    def patched(self, patch_id: str) -> bool:
        """True for runs that reach this line after the patch was deployed.

        Lets old runs finish on the old path: ``if ctx.patched("v2"): new() else: old()``.
        """
        return self._run.patched(patch_id)

    @property
    def command_count(self) -> int:
        """How much history this run has produced. Use to decide when to continue as new."""
        return self._run.command_count

    def continue_as_new(self, input: Any) -> NoReturn:
        """Ends this run and carries on in a new one with an empty history."""
        dumps(input)  # fail here, where the traceback is useful
        raise ContinueAsNew(input)


@dataclass
class StepContext:
    """Passed to every step as its first argument."""

    run_id: str
    step_id: int
    name: str
    attempt: int
    #: The same on every attempt of this step, and on no other step.
    idempotency_key: str
    #: Set when the step was cancelled or its lease was lost. Long-running plain
    #: functions should check it; async steps are cancelled automatically.
    cancelled: threading.Event = field(default_factory=threading.Event)
    _tx: psycopg.Connection[Any] | None = None

    @property
    def tx(self) -> psycopg.Connection[Any]:
        """The open transaction of a ``transactional`` step."""
        if self._tx is None:
            raise RuntimeError("ctx.tx is only available in steps with effect='transactional'")
        return self._tx
