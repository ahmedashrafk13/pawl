"""Command line: ``pawl worker MODULE``, ``pawl start WORKFLOW``, ``pawl replay FILE MODULE``."""

from __future__ import annotations

import argparse
import importlib
import json
import logging
import os
import sys

from .client import Client
from .errors import NonDeterminismError
from .registry import WORKFLOWS
from .replay import replay
from .worker import Worker


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pawl")
    parser.add_argument("--url", default=os.environ.get("PAWL_URL", "http://127.0.0.1:7070"))
    commands = parser.add_subparsers(dest="command", required=True)

    worker = commands.add_parser("worker", help="run the workflows and steps defined in MODULES")
    worker.add_argument("modules", nargs="+")
    worker.add_argument("--queue", default="default")
    worker.add_argument("--concurrency", type=int, default=8)
    worker.add_argument("-v", "--verbose", action="store_true")

    start = commands.add_parser("start", help="start a run and print its id")
    start.add_argument("workflow")
    start.add_argument("input", nargs="?", default="null", help="JSON")

    history = commands.add_parser("history", help="print a run's history as JSON")
    history.add_argument("run_id")

    check = commands.add_parser("replay", help="check a saved history against the code in MODULES")
    check.add_argument("file")
    check.add_argument("modules", nargs="+")

    args = parser.parse_args(argv)
    sys.path.insert(0, os.getcwd())
    for module in getattr(args, "modules", []):
        importlib.import_module(module)

    if args.command == "worker":
        logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(message)s")
        logging.getLogger("httpx").setLevel(logging.WARNING)
        logging.getLogger("httpcore").setLevel(logging.WARNING)
        Worker(args.url, queue=args.queue, concurrency=args.concurrency).run_forever()
    elif args.command == "start":
        print(Client(args.url).start(args.workflow, json.loads(args.input)))
    elif args.command == "history":
        json.dump(Client(args.url).history(args.run_id), sys.stdout, indent=1)
    elif args.command == "replay":
        with open(args.file, encoding="utf-8") as handle:
            events = json.load(handle)
        name = events[0]["data"]["workflow"]
        try:
            replay(events, WORKFLOWS[name])
        except NonDeterminismError as exc:
            print(f"DIVERGED {name}: {exc}")
            return 1
        print(f"ok {name}: {len(events)} events")
    return 0


if __name__ == "__main__":
    sys.exit(main())
