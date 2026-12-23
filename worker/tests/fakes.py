"""Stand-ins shared by the tests."""

import json
from datetime import UTC, datetime, timedelta

from pawl.replay import WorkflowRun

T0 = datetime(2026, 1, 1, tzinfo=UTC)
CLOSING = {"complete", "fail", "cancelled", "continue"}
EVENT_FOR = {
    "step": "StepScheduled",
    "timer": "TimerStarted",
    "interrupt": "InterruptRaised",
    "child": "ChildStarted",
    "checkpoint": "CheckpointRecorded",
    "patch": "PatchRecorded",
    "cancel": "CommandCancelled",
}


class FakeServer:
    """Just enough control plane to grow a history."""

    def __init__(self, definition, input=None):
        self.definition = definition
        self.events = []
        self.run = WorkflowRun("r", definition)
        self.closed = None
        self.add("RunStarted", data={"workflow": definition.name, "seed": "s"}, payload=input)

    def add(self, type, cmd_id=None, data=None, payload=None):
        seq = len(self.events) + 1
        ts = (T0 + timedelta(seconds=seq)).isoformat()
        self.events.append(
            {"seq": seq, "type": type, "cmd_id": cmd_id, "data": data or {}, "payload": json.dumps(payload), "ts": ts}
        )

    def record(self, commands):
        for c in commands:
            if c["type"] in CLOSING:
                self.closed = c
                continue
            data = {k: v for k, v in c.items() if k not in ("type", "cmd_id", "input", "payload")}
            self.add(EVENT_FOR[c["type"]], c["cmd_id"], data)
            self.events[-1]["payload"] = c.get("input", c.get("payload"))

    def advance(self):
        commands = self.run.feed([e for e in self.events if e["seq"] > self.run.applied_seq])
        self.record(commands)
        return commands
