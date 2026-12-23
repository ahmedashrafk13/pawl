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

import examples.analyst_graph  # noqa: F401

HISTORIES = sorted((Path(__file__).parent / "histories").glob("*.json"))


@pytest.mark.parametrize("path", HISTORIES, ids=lambda p: p.stem)
def test_recorded_history_still_replays(path):
    events = json.loads(path.read_text(encoding="utf-8"))
    replay(events, WORKFLOWS[events[0]["data"]["workflow"]])
