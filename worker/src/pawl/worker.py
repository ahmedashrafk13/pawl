"""The worker process: polls for work, replays workflows, runs steps."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import os
import signal
import socket
import time
import uuid
from collections import OrderedDict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
from pydantic import ValidationError

from .context import StepContext
from .errors import NonDeterminismError, NonRetryable, NotExecuted, PayloadTooLarge
from .faults import fault
from .registry import STEPS, WORKFLOWS, StepDef, WorkflowDef
from .replay import WorkflowRun
from .serde import dumps, loads

log = logging.getLogger("pawl.worker")


class LeaseLost(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class Rejected(Exception):
    """The control plane refused the request itself. Repeating it will not help."""


class Worker:
    def __init__(
        self,
        url: str = "http://127.0.0.1:7070",
        *,
        queue: str = "default",
        workflows: Iterable[WorkflowDef] | None = None,
        steps: Iterable[StepDef] | None = None,
        concurrency: int = 8,
        task_concurrency: int = 2,
        cache_size: int = 200,
        workflow_timeout: float = 5.0,
        effects_dsn: str | None = None,
        api_token: str | None = None,
        wait_ms: int = 10_000,
    ) -> None:
        self.id = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.queue = queue
        self.workflows = {w.name: w for w in (WORKFLOWS.values() if workflows is None else workflows)}
        self.steps = {s.name: s for s in (STEPS.values() if steps is None else steps)}
        self.concurrency = concurrency if self.steps else 0
        self.task_concurrency = task_concurrency if self.workflows else 0
        self.cache_size = cache_size
        self.workflow_timeout = workflow_timeout
        self.effects_dsn = effects_dsn or os.environ.get("PAWL_EFFECTS_DSN")
        self.wait_ms = wait_ms
        self._cache: OrderedDict[str, WorkflowRun] = OrderedDict()
        self._stopping = asyncio.Event()
        # Several control planes, comma separated: on trouble, try the next one.
        self._urls = [u.strip().rstrip("/") for u in url.split(",")]
        token = api_token or os.environ.get("PAWL_API_TOKEN")
        self._http = httpx.AsyncClient(
            headers={"authorization": f"Bearer {token}"} if token else {},
            timeout=httpx.Timeout(10.0, read=wait_ms / 1000 + 10),
            limits=httpx.Limits(max_connections=None, max_keepalive_connections=self.concurrency + 8),
        )
        self._threads = ThreadPoolExecutor(max_workers=max(4, self.concurrency * 2), thread_name_prefix="step")
        self._replays = ThreadPoolExecutor(max_workers=max(1, task_concurrency) + 4, thread_name_prefix="workflow")

    # -- lifecycle -----------------------------------------------------------

    def stop(self) -> None:
        """Stop taking work. Steps already running are allowed to finish."""
        self._stopping.set()

    async def run(self) -> None:
        if any(s.effect == "transactional" for s in self.steps.values()):
            if not self.effects_dsn:
                raise ValueError("transactional steps need effects_dsn (or PAWL_EFFECTS_DSN)")
            from . import effects  # only workers with transactional steps load a database driver

            await asyncio.get_running_loop().run_in_executor(self._threads, effects.ensure_table, self.effects_dsn)
        loops = [self._register_loop()]
        loops += [self._step_loop() for _ in range(self.concurrency)]
        loops += [self._task_loop() for _ in range(self.task_concurrency)]
        log.info(
            "worker %s on queue %r: %d workflows, %d steps", self.id, self.queue, len(self.workflows), len(self.steps)
        )
        try:
            async with asyncio.TaskGroup() as group:
                for loop in loops:
                    group.create_task(loop)
        finally:
            await self._http.aclose()
            self._threads.shutdown(wait=False, cancel_futures=True)
            self._replays.shutdown(wait=False, cancel_futures=True)

    def run_forever(self) -> None:
        async def main() -> None:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    loop.add_signal_handler(sig, self.stop)
                except NotImplementedError:  # Windows
                    signal.signal(sig, lambda *_: loop.call_soon_threadsafe(self.stop))
            await self.run()

        asyncio.run(main())

    async def _register_loop(self) -> None:
        body = {"worker": self.id, "queue": self.queue, "workflows": [*self.workflows], "steps": [*self.steps]}
        while not self._stopping.is_set():
            await self._post("/worker/register", body)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stopping.wait(), 5)

    # -- transport -----------------------------------------------------------

    async def _post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        return await self._request("POST", path, json=body)

    async def _request(self, method: str, path: str, **options: Any) -> dict[str, Any]:
        """Asks until there is a definite answer.

        Every endpoint is safe to repeat with the same token, so "did it arrive?"
        never has to be answered. We just ask again.
        """
        delay = 0.05
        while True:
            try:
                response = await self._http.request(method, self._urls[0] + path, **options)
                if response.status_code < 400:
                    return response.json()  # type: ignore[no-any-return]
                if response.status_code < 500 and response.status_code != 429:
                    error = response.json()
                    if response.status_code == 409 or error.get("error") == "unknown_token":
                        raise LeaseLost(error.get("error", ""))
                    raise Rejected(f"{response.status_code} {error.get('error')}: {error.get('message')}")
                reason = f"HTTP {response.status_code}"
            except (httpx.TransportError, ValueError) as exc:
                reason = type(exc).__name__
            self._urls.append(self._urls.pop(0))
            log.debug("%s failed (%s), retrying in %.2fs", path, reason, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 2.0)

    async def _poll(self, path: str, field: str, body: dict[str, Any]) -> dict[str, Any] | None:
        """Long-polls for work, giving up promptly on shutdown."""
        request = asyncio.ensure_future(self._post(path, {**body, "worker": self.id, "queue": self.queue}))
        stop = asyncio.ensure_future(self._stopping.wait())
        await asyncio.wait({request, stop}, return_when=asyncio.FIRST_COMPLETED)
        stop.cancel()
        if not request.done():
            request.cancel()
            return None
        return request.result()[field]  # type: ignore[no-any-return]

    # -- steps ---------------------------------------------------------------

    async def _step_loop(self) -> None:
        while not self._stopping.is_set():
            token = uuid.uuid4().hex
            lease = await self._poll(
                "/worker/poll/step", "step", {"token": token, "names": [*self.steps], "wait_ms": self.wait_ms}
            )
            if lease is None:
                continue
            fault("step.claimed")
            try:
                await self._run_step(lease)
            except LeaseLost as exc:
                log.info("%s #%s: %s", lease["name"], lease["cmd_id"], exc.code)
            except Rejected as exc:
                log.error("%s #%s: %s", lease["name"], lease["cmd_id"], exc)

    async def _run_step(self, lease: dict[str, Any]) -> None:
        base = f"/worker/steps/{lease['token']}"
        ctx = StepContext(
            run_id=lease["run_id"],
            step_id=lease["cmd_id"],
            name=lease["name"],
            attempt=lease["attempt"],
            idempotency_key=lease["idempotency_key"],
        )
        clock = asyncio.get_running_loop().time
        expires = clock() + lease["expires_in_ms"] / 1000
        if lease["effect"] == "at_most_once" and lease["mode"] == "execute":
            # The answer to our poll may have sat in a socket buffer while this
            # process was frozen, so the lease can be long gone. For a tool that
            # must not run twice, make sure before acting.
            expires = clock() + lease["lease_ms"] / 1000
            try:
                await self._post(f"{base}/heartbeat", {})
            except LeaseLost as exc:
                if exc.code != "cancelled":
                    # We know something the control plane does not: it never ran.
                    await self._post(
                        f"{base}/fail", _error(NotExecuted("lease ended before the start"), retryable=True)
                    )
                raise
        work = asyncio.ensure_future(self._call(self.steps[lease["name"]], ctx, lease, expires))
        beat = asyncio.ensure_future(self._heartbeat(base, lease, expires))
        try:
            await asyncio.wait({work, beat}, timeout=lease["timeout_ms"] / 1000, return_when=asyncio.FIRST_COMPLETED)
            if not work.done():
                # Cancelled, out of time, or the lease is gone. Say nothing: the
                # control plane already knows, and decides what it means.
                ctx.cancelled.set()
                work.cancel()
                await asyncio.wait({work}, timeout=5)
                return
        finally:
            beat.cancel()
        fault("step.executed")
        outcome, body = work.result()
        await self._post(f"{base}/{outcome}", body)
        fault("step.reported")

    async def _heartbeat(self, base: str, lease: dict[str, Any], expires: float) -> None:
        """Keeps the lease alive. Returns when the step should be abandoned.

        The worker holds itself to the lease by its own clock. If heartbeats stop
        getting through, it gives the step up before the control plane hands it
        to someone else, instead of finding out afterwards.
        """
        # One exception: nobody will ever take over an at-most-once step that has
        # no probe. Killing it would only make its outcome harder to know, so let
        # it finish; the late report settles the question.
        keep_going = lease["effect"] == "at_most_once" and self.steps[lease["name"]].reconcile is None
        clock = asyncio.get_running_loop().time
        try:
            while True:
                await asyncio.sleep(max(0.0, min(lease["lease_ms"] / 3000, expires - clock())))
                sent = clock()
                async with asyncio.timeout_at(expires):
                    await self._post(f"{base}/heartbeat", {})
                expires = sent + lease["lease_ms"] / 1000
        except LeaseLost as exc:
            if exc.code == "cancelled" or not keep_going:
                return
        except (TimeoutError, Rejected):
            if not keep_going:
                return
        await asyncio.Event().wait()

    async def _call(
        self, step: StepDef, ctx: StepContext, lease: dict[str, Any], expires: float
    ) -> tuple[str, dict[str, Any]]:
        """Runs a step function. Returns (endpoint, body) to report."""
        try:
            try:
                args = step.validate(loads(lease["input"]))
            except ValidationError as exc:
                raise NonRetryable(f"invalid arguments: {exc}") from exc
            probing = lease["mode"] == "reconcile"
            fn = step.reconcile if probing else step.fn
            assert fn is not None

            def last_check() -> None:
                # Not for probes: a late probe is harmless, and "not executed" from
                # one would be a claim about the original call.
                if lease["effect"] == "at_most_once" and not probing and time.monotonic() >= expires:
                    raise NotExecuted("lease ended before the start")

            def in_worker_thread() -> Any:
                last_check()
                return fn(ctx, **args)

            if step.effect == "transactional":
                from . import effects

                assert self.effects_dsn is not None
                dsn = self.effects_dsn

                def in_transaction(tx: Any) -> Any:
                    ctx._tx = tx
                    return fn(ctx, **args)

                result = await self._in_thread(lambda: effects.run_once(dsn, ctx.idempotency_key, in_transaction))
            elif inspect.iscoroutinefunction(fn):
                last_check()
                result = await fn(ctx, **args)
            else:
                result = await self._in_thread(in_worker_thread)
            return "complete", {"result": dumps(result)}
        except NotExecuted as exc:
            if lease["mode"] == "reconcile":
                return "not_executed", {}
            return "fail", _error(exc, retryable=True)
        except (NonRetryable, PayloadTooLarge) as exc:
            return "fail", _error(exc, retryable=False)
        except Exception as exc:
            # An at-most-once tool that raised may still have done its work, so
            # an ordinary exception is not a licence to run it again.
            blind = lease["effect"] == "at_most_once" and lease["mode"] == "execute"
            return "fail", _error(exc, retryable=not blind)

    async def _in_thread(self, fn: Any) -> Any:
        return await asyncio.get_running_loop().run_in_executor(self._threads, fn)

    # -- workflows -----------------------------------------------------------

    async def _task_loop(self) -> None:
        while not self._stopping.is_set():
            token = uuid.uuid4().hex
            cached = {run_id: run.applied_seq for run_id, run in self._cache.items()}
            task = await self._poll(
                "/worker/poll/task",
                "task",
                {"token": token, "workflows": [*self.workflows], "cached": cached, "wait_ms": self.wait_ms},
            )
            if task is None:
                continue
            fault("task.claimed")
            try:
                await self._run_task(task)
            except LeaseLost:
                pass  # another worker has the run now; our copy was dropped
            except Rejected as exc:
                log.error("run %s: %s", task["run_id"], exc)
                await self._fail_task(task, exc)

    async def _run_task(self, task: dict[str, Any]) -> None:
        run_id, events = task["run_id"], task["events"]
        # Popping, not peeking: if anything below goes wrong the in-memory copy
        # is gone and the next attempt rebuilds it from history.
        run = self._cache.pop(run_id, None)
        if run is not None and run.applied_seq >= task["from_seq"]:
            # Ahead when another task loop advanced this run while our poll was waiting.
            events = [e for e in events if e["seq"] > run.applied_seq]
        else:
            run = WorkflowRun(run_id, self.workflows[task["workflow"]])
            if task["from_seq"] > 0:
                events = await self._full_history(run_id, events[-1]["seq"])
        try:
            replaying = asyncio.get_running_loop().run_in_executor(self._replays, run.feed, events)
            commands = await asyncio.wait_for(replaying, self.workflow_timeout)
        except NonDeterminismError as exc:
            log.error("run %s: %s", run_id, exc)
            await self._fail_task(task, exc)
            return
        except TimeoutError:
            error = RuntimeError(f"workflow code blocked for {self.workflow_timeout}s; move slow work into a step")
            log.error("run %s: %s", run_id, error)
            await self._fail_task(task, error)
            return
        fault("task.executed")
        answer = await self._post(f"/worker/tasks/{task['token']}/complete", {"commands": commands})
        fault("task.reported")
        if answer["outcome"] == "applied" and not run.closed:
            self._cache[run_id] = run
            while len(self._cache) > self.cache_size:
                self._cache.popitem(last=False)

    async def _full_history(self, run_id: str, upto: int) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        while not events or events[-1]["seq"] < upto:
            after = events[-1]["seq"] if events else 0
            events += (await self._request("GET", f"/api/runs/{run_id}/events", params={"after": after}))["events"]
        return [e for e in events if e["seq"] <= upto]

    async def _fail_task(self, task: dict[str, Any], exc: BaseException) -> None:
        with contextlib.suppress(LeaseLost, Rejected):
            await self._post(f"/worker/tasks/{task['token']}/fail", _error(exc, retryable=True))


def _error(exc: BaseException, *, retryable: bool) -> dict[str, Any]:
    return {"error": {"type": type(exc).__name__, "message": str(exc)[:8000], "retryable": retryable}}
