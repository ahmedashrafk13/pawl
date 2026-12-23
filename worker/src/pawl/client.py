"""Start and steer runs from ordinary Python code."""

from __future__ import annotations

import os
import time
from typing import Any

import httpx

from .errors import PawlError
from .registry import WorkflowDef
from .serde import dumps, loads


class RunFailed(PawlError):
    def __init__(self, run_id: str, status: str, error: dict[str, Any] | None) -> None:
        detail = f": {error['type']}: {error['message']}" if error else ""
        super().__init__(f"run {run_id} {status}{detail}")
        self.run_id, self.status, self.error = run_id, status, error


class Client:
    def __init__(self, url: str = "http://127.0.0.1:7070", api_token: str | None = None) -> None:
        token = api_token or os.environ.get("PAWL_API_TOKEN")
        headers = {"authorization": f"Bearer {token}"} if token else {}
        self._http = httpx.Client(base_url=url, headers=headers, timeout=40)

    def _call(self, method: str, path: str, **kwargs: Any) -> Any:
        response = self._http.request(method, path, **kwargs)
        if response.status_code >= 400:
            try:
                body = response.json()
            except ValueError:
                body = {}
            raise PawlError(f"{response.status_code} {body.get('error')}: {body.get('message')}")
        return response.json()

    def start(
        self,
        workflow: WorkflowDef | str,
        input: Any = None,
        *,
        queue: str = "default",
        idempotency_key: str | None = None,
    ) -> str:
        """Starts a run and returns its id. The same idempotency key returns the same run."""
        name = workflow if isinstance(workflow, str) else workflow.name
        body = {"workflow": name, "queue": queue, "input_json": dumps(input)}
        if idempotency_key:
            body["idempotency_key"] = idempotency_key
        return self._call("POST", "/api/runs", json=body)["id"]  # type: ignore[no-any-return]

    def result(self, run_id: str, timeout: float = 60) -> Any:
        """Waits for the run and returns its result. Raises RunFailed."""
        deadline = time.monotonic() + timeout
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError(f"run {run_id} still running after {timeout}s")
            run = self._call("GET", f"/api/runs/{run_id}/result", params={"wait_ms": int(min(left, 20) * 1000)})
            if run["status"] == "completed":
                return loads(run["result"])
            if run["status"] in ("failed", "cancelled"):
                raise RunFailed(run["id"], run["status"], run["error"])

    def get(self, run_id: str) -> dict[str, Any]:
        return self._call("GET", f"/api/runs/{run_id}")  # type: ignore[no-any-return]

    def history(self, run_id: str) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        while True:
            after = events[-1]["seq"] if events else 0
            page = self._call("GET", f"/api/runs/{run_id}/events", params={"after": after})["events"]
            if not page:
                return events
            events += page

    def signal(self, run_id: str, name: str, payload: Any = None, *, dedupe_key: str | None = None) -> None:
        body = {"name": name, "payload_json": dumps(payload)}
        if dedupe_key:
            body["dedupe_key"] = dedupe_key
        self._call("POST", f"/api/runs/{run_id}/signal", json=body)

    def cancel(self, run_id: str, reason: str = "cancelled by client") -> None:
        self._call("POST", f"/api/runs/{run_id}/cancel", json={"reason": reason})

    def terminate(self, run_id: str, reason: str = "terminated by client") -> None:
        self._call("POST", f"/api/runs/{run_id}/terminate", json={"reason": reason})

    def interrupts(self, run_id: str | None = None) -> list[dict[str, Any]]:
        """Questions waiting for a human."""
        found = self._call("GET", "/api/interrupts")["interrupts"]
        return [{**i, "payload": loads(i["payload"])} for i in found if run_id in (None, i["run_id"])]

    def resolve(self, interrupt: dict[str, Any], value: Any, actor: str = "client") -> None:
        path = f"/api/runs/{interrupt['run_id']}/interrupts/{interrupt['cmd_id']}/resolve"
        self._call("POST", path, json={"kind": interrupt["kind"], "value_json": dumps(value), "actor": actor})

    def fork(self, run_id: str, at_seq: int, **override: Any) -> str:
        """Branches a run at an event. Pass ``override=value`` to change that event's result."""
        body: dict[str, Any] = {"at_seq": at_seq}
        if "override" in override:
            body["override_json"] = dumps(override["override"])
        return self._call("POST", f"/api/runs/{run_id}/fork", json=body)["id"]  # type: ignore[no-any-return]
