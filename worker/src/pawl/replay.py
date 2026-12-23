"""Deterministic execution of workflow code.

A run's state is never stored. It is recomputed by feeding the run's history to
its workflow function. That works because the function runs on ``ReplayLoop``, an
asyncio event loop with no I/O and no clock: the only things that ever wake it
up are history events, applied one at a time, each followed by running every
ready callback until nothing is left to do. What the code does next is therefore
a pure function of the events so far, no matter which process is asking, how
events were batched when they first arrived, or how often it has been replayed.

Because it is a real event loop, the standard library works unchanged inside a
workflow: ``asyncio.gather`` and ``TaskGroup`` run steps in parallel, and
``asyncio.sleep`` and ``asyncio.timeout`` become timers that survive restarts.
"""

from __future__ import annotations

import asyncio
import contextvars
import itertools
from collections import deque
from collections.abc import Coroutine
from datetime import datetime
from typing import Any

from .context import Context
from .errors import ChildError, ContinueAsNew, NonDeterminismError, StepError
from .registry import WorkflowDef
from .serde import dumps, loads

Event = dict[str, Any]
Command = dict[str, Any]

# Command type -> (event type that records it, fields replay must agree on)
_RECORDED_AS: dict[str, tuple[str, tuple[tuple[str, str], ...]]] = {
    "step": ("StepScheduled", (("name", "name"),)),
    "timer": ("TimerStarted", ()),
    "interrupt": ("InterruptRaised", ()),
    "child": ("ChildStarted", (("workflow", "workflow"),)),
    "checkpoint": ("CheckpointRecorded", (("label", "label"),)),
    "patch": ("PatchRecorded", (("patch_id", "patch_id"),)),
    "cancel": ("CommandCancelled", (("target", "target"),)),
}
COMMAND_EVENTS = frozenset(event for event, _ in _RECORDED_AS.values())
_PAYLOAD_FIELD = {"step": "input", "interrupt": "payload", "child": "input", "checkpoint": "payload"}


class ReplayTask(asyncio.Task[Any]):
    """A task with a stable hash.

    asyncio keeps tasks in sets. With the default address-based hash, the order
    in which a TaskGroup cancels its children would differ between processes.
    """

    def __init__(self, coro: Coroutine[Any, Any, Any], *, seq: int, **kwargs: Any) -> None:
        self._seq = seq
        super().__init__(coro, **kwargs)
        self._log_destroy_pending = False  # abandoned runs are evicted mid-await by design

    def __hash__(self) -> int:
        return self._seq


class CommandFuture(asyncio.Future[Any]):
    """The pending result of a command. Cancelling it withdraws the command."""

    def __init__(self, loop: ReplayLoop, cmd_id: int) -> None:
        super().__init__(loop=loop)
        self._replay, self.cmd_id = loop, cmd_id

    def __hash__(self) -> int:
        return -self.cmd_id - 2

    def cancel(self, msg: Any = None) -> bool:
        cancelled = super().cancel(msg)
        if cancelled:
            self._replay.run.withdraw(self.cmd_id)
        return cancelled


class ReplayLoop(asyncio.AbstractEventLoop):
    def __init__(self, run: WorkflowRun) -> None:
        self.run = run
        self.now = 0.0
        self.ready: deque[asyncio.Handle] = deque()
        self._timers: dict[int, int] = {}  # id(handle) -> cmd_id
        self._task_seq = itertools.count(1)

    def drain(self) -> None:
        previous = asyncio._get_running_loop()
        asyncio._set_running_loop(self)
        try:
            while self.ready and self.run.fatal is None:
                handle = self.ready.popleft()
                if not handle.cancelled():
                    handle._run()
        finally:
            asyncio._set_running_loop(previous)

    def time(self) -> float:
        return self.now

    def get_debug(self) -> bool:
        return False

    def is_running(self) -> bool:
        return True

    def is_closed(self) -> bool:
        return False

    def call_soon(self, callback: Any, *args: Any, context: contextvars.Context | None = None) -> asyncio.Handle:  # type: ignore[override]
        handle = asyncio.Handle(callback, args, self, context)
        self.ready.append(handle)
        return handle

    def call_later(  # type: ignore[override]
        self, delay: float, callback: Any, *args: Any, context: contextvars.Context | None = None
    ) -> asyncio.TimerHandle:
        return self.call_at(self.now + delay, callback, *args, context=context)

    def call_at(  # type: ignore[override]
        self, when: float, callback: Any, *args: Any, context: contextvars.Context | None = None
    ) -> asyncio.TimerHandle:
        handle = asyncio.TimerHandle(when, callback, args, self, context)
        cmd_id = self.run.emit({"type": "timer", "fire_at": round(when * 1000, 3)})
        self._timers[id(handle)] = cmd_id
        self.run.pending[cmd_id] = handle
        return handle

    def _timer_handle_cancelled(self, handle: asyncio.TimerHandle) -> None:
        cmd_id = self._timers.pop(id(handle), None)
        if cmd_id is not None:
            self.run.withdraw(cmd_id)

    def fire(self, handle: asyncio.TimerHandle) -> None:
        self._timers.pop(id(handle), None)
        self.ready.append(handle)

    def create_future(self) -> asyncio.Future[Any]:
        return asyncio.Future(loop=self)

    def create_task(self, coro: Any, **kwargs: Any) -> asyncio.Task[Any]:
        kwargs.pop("eager_start", None)
        return ReplayTask(coro, seq=next(self._task_seq), loop=self, **kwargs)

    def call_exception_handler(self, context: dict[str, Any]) -> None:
        pass  # failures surface through the main task

    def run_in_executor(self, executor: Any, func: Any, *args: Any) -> Any:  # type: ignore[override]
        raise RuntimeError("workflow code cannot run threads or do I/O; move this into a step")


class WorkflowRun:
    """One run, held in memory, advanced by feeding it events."""

    def __init__(self, run_id: str, definition: WorkflowDef, *, strict: bool = False) -> None:
        self.run_id = run_id
        self.applied_seq = 0
        self.fatal: BaseException | None = None
        self.pending: dict[int, CommandFuture | asyncio.TimerHandle] = {}
        self.loop = ReplayLoop(self)  # type: ignore[abstract]  # the rest raise NotImplementedError, as intended
        self._definition = definition
        self._strict = strict
        self._main: asyncio.Task[Any] | None = None
        self._emitted: list[Command] = []
        self._recorded: list[Event] = []
        self._signals: dict[str, deque[Any]] = {}
        self._waiters: dict[str, deque[asyncio.Future[Any]]] = {}

    @property
    def closed(self) -> bool:
        return self._main is not None and self._main.done()

    # -- driven by the worker ------------------------------------------------

    def feed(self, events: list[Event]) -> list[Command]:
        """Applies new events and returns the commands history does not have yet."""
        for event in events:
            if event["type"] in COMMAND_EVENTS:
                self._recorded.append(event)
                index = len(self._recorded) - 1
                if index < len(self._emitted):  # emitted before the server had recorded it
                    self._check(event, self._emitted[index])
        for event in events:
            self._raise_if_fatal()
            if event["type"] not in COMMAND_EVENTS and not self.closed:
                self._apply(event)
                self.loop.drain()
            self.applied_seq = event["seq"]
        self._raise_if_fatal()
        if len(self._emitted) < len(self._recorded):
            missing = self._recorded[len(self._emitted)]
            raise NonDeterminismError(
                f"history has {_describe(missing)} as command {missing['cmd_id']}, but the code never issued it"
            )
        commands = self._emitted[len(self._recorded) :]
        if self._main is not None and self._main.done():
            commands = [*commands, self._closing_command(self._main)]
        return commands

    def _raise_if_fatal(self) -> None:
        if self.fatal is not None:
            raise self.fatal

    def _apply(self, event: Event) -> None:
        kind, data = event["type"], event["data"]
        self.loop.now = datetime.fromisoformat(event["ts"]).timestamp()
        if kind == "RunStarted":
            context = Context(self, seed=data["seed"])
            self._main = self.loop.create_task(self._definition.fn(context, loads(event["payload"])))
        elif kind == "SignalReceived":
            self._deliver_signal(data["name"], loads(event["payload"]))
        elif kind == "CancelRequested":
            assert self._main is not None
            self._main.cancel(data.get("reason"))
        elif event["cmd_id"] is not None:
            waiting = self.pending.pop(event["cmd_id"], None)
            if isinstance(waiting, asyncio.TimerHandle):
                self.loop.fire(waiting)
            elif waiting is not None and not waiting.done():
                error = data.get("error") or {}
                if kind == "StepFailed":
                    name = self._emitted[event["cmd_id"] - 1]["name"]
                    waiting.set_exception(StepError(name, error["type"], error["message"], data["attempts"]))
                elif kind == "ChildFailed":
                    waiting.set_exception(
                        ChildError(
                            data["child_run_id"], data["status"], error.get("type", ""), error.get("message", "")
                        )
                    )
                else:
                    waiting.set_result(loads(event["payload"]))

    def _closing_command(self, main: asyncio.Task[Any]) -> Command:
        if main.cancelled():
            return {"type": "cancelled"}
        error = main.exception()
        if error is None:
            try:
                return {"type": "complete", "payload": dumps(main.result())}
            except Exception as exc:
                error = exc
        if isinstance(error, ContinueAsNew):
            unread = [{"name": n, "payload": dumps(v)} for n, values in self._signals.items() for v in values]
            return {"type": "continue", "input": dumps(error.input), "signals": unread}
        return {
            "type": "fail",
            "error": {"type": type(error).__name__, "message": str(error)[:8000], "retryable": False},
        }

    # -- called from workflow code, through Context --------------------------

    def emit(self, command: Command) -> int:
        index = len(self._emitted)
        if index < len(self._recorded):
            self._check(self._recorded[index], command)
        self._emitted.append({**command, "cmd_id": index + 1})
        return index + 1

    def issue(self, command: Command) -> CommandFuture:
        cmd_id = self.emit(command)
        future = CommandFuture(self.loop, cmd_id)
        self.pending[cmd_id] = future
        return future

    def withdraw(self, cmd_id: int) -> None:
        if self.pending.pop(cmd_id, None) is not None:
            self.emit({"type": "cancel", "target": cmd_id})

    def patched(self, patch_id: str) -> bool:
        index = len(self._emitted)
        if index < len(self._recorded):
            event = self._recorded[index]
            if event["type"] != "PatchRecorded" or event["data"]["patch_id"] != patch_id:
                return False  # this run passed here before the patch existed
        self.emit({"type": "patch", "patch_id": patch_id})
        return True

    def next_signal(self, name: str) -> asyncio.Future[Any]:
        future = self.loop.create_future()
        buffered = self._signals.get(name)
        if buffered:
            future.set_result(buffered.popleft())
        else:
            self._waiters.setdefault(name, deque()).append(future)
        return future

    def _deliver_signal(self, name: str, value: Any) -> None:
        waiters = self._waiters.get(name, deque())
        while waiters:
            waiter = waiters.popleft()
            if not waiter.done():
                waiter.set_result(value)
                return
        self._signals.setdefault(name, deque()).append(value)

    @property
    def command_count(self) -> int:
        return len(self._emitted)

    # -- determinism check ---------------------------------------------------

    def _check(self, event: Event, command: Command) -> None:
        recorded_as, fields = _RECORDED_AS[command["type"]]
        same = event["type"] == recorded_as and all(event["data"].get(e) == command[c] for e, c in fields)
        if same and self._strict and (field := _PAYLOAD_FIELD.get(command["type"])):
            same = event["payload"] == command[field]
        if not same:
            self.fatal = NonDeterminismError(
                f"command {event['cmd_id']}: history has {_describe(event)}, the code issued "
                f"{command['type']} {command.get('name') or command.get('workflow') or ''}".rstrip()
            )
            raise self.fatal


def _describe(event: Event) -> str:
    data = event["data"]
    name = data.get("name") or data.get("workflow") or data.get("label") or data.get("patch_id") or ""
    return f"{event['type']} {name}".rstrip()


def replay(history: list[Event], definition: WorkflowDef, *, strict: bool = True) -> list[Command]:
    """Checks a recorded history against current code. Raises NonDeterminismError.

    Export histories from production, keep them next to your tests, and a deploy
    that would strand running workflows fails in CI instead.
    """
    return WorkflowRun("replay", definition, strict=strict).feed(history)
