"""Histories of real runs, replayed against today's code.

If this fails, runs already in flight would stall when the change is deployed.
Put the change behind ``ctx.patched(...)`` instead of editing the file.
"""

import json
import sys
from pathlib import Path

import pytest

from pawl.registry import WORKFLOWS
from pawl.replay import replay

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from examples import analyst_graph

HISTORIES = sorted((Path(__file__).parent / "histories").glob("*.json"))


@pytest.mark.parametrize("path", HISTORIES, ids=lambda p: p.stem)
def test_recorded_history_still_replays(path, monkeypatch):
    events = json.loads(path.read_text(encoding="utf-8"))
    # The model is configuration, and replay compares step inputs to the letter.
    asked = next(e for e in events if e["type"] == "StepScheduled" and e["data"]["name"] == "llm.generate")
    monkeypatch.setattr(analyst_graph, "MODEL", json.loads(asked["payload"])["model"])
    replay(events, WORKFLOWS[events[0]["data"]["workflow"]])
