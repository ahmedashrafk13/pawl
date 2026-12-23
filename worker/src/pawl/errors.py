from __future__ import annotations


class PawlError(Exception):
    """Base class for errors raised by the SDK."""


class StepError(PawlError):
    """A step failed for good. Raised inside workflow code, where it can be caught."""

    def __init__(self, step: str, type: str, message: str, attempts: int = 0) -> None:
        super().__init__(f"{step}: {type}: {message}")
        self.step, self.type, self.message, self.attempts = step, type, message, attempts


class ChildError(PawlError):
    """A child workflow failed or was cancelled."""

    def __init__(self, run_id: str, status: str, type: str, message: str) -> None:
        super().__init__(f"child {run_id} {status}: {type}: {message}")
        self.run_id, self.status, self.type, self.message = run_id, status, type, message


class NonRetryable(PawlError):
    """Raise from a step to fail it now, whatever its retry policy says."""


class NotExecuted(PawlError):
    """Raise from an at-most-once tool, or its reconcile probe, to state that the
    side effect definitely did not happen. This is what makes a retry safe."""


class PayloadTooLarge(PawlError):
    """A value exceeds the 1 MiB payload limit. Store it elsewhere, pass a reference."""


class NonDeterminismError(BaseException):
    """Workflow code no longer matches the run's history.

    A BaseException so that a broad ``except Exception`` in workflow code cannot
    swallow it and carry on down the wrong path.
    """


class ContinueAsNew(BaseException):
    """Internal: unwinds the workflow so it can restart with a fresh history."""

    def __init__(self, input: object) -> None:
        super().__init__("continue as new")
        self.input = input
