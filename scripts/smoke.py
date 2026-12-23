"""Drives the refund agent through a running deployment, approval included.

python scripts/smoke.py [URL]
"""

from __future__ import annotations

import random
import sys
import time

import httpx

from pawl import Client


def main() -> None:
    client = Client(sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:7070")
    order = f"A-{random.randrange(2000, 2500)}"
    deadline = time.monotonic() + 180
    while True:
        try:
            run = client.start("refund_agent", {"message": f"Order {order}: the desk motor died. Please refund me."})
            break
        except httpx.TransportError:
            if time.monotonic() > deadline:
                raise
            time.sleep(1)
    print("started", run)
    while not (questions := client.interrupts(run)):
        if time.monotonic() > deadline:
            sys.exit(f"the agent never asked for approval: {client.get(run)}")
        time.sleep(0.5)
    print("asked:", questions[0]["payload"]["question"])
    client.resolve(questions[0], {"action": "approve"}, actor="smoke test")
    answer = client.result(run, timeout=180)
    print("answer:", answer)
    assert answer == f"Refunded $649.00 on order {order} and emailed jon@example.com.", answer


if __name__ == "__main__":
    main()
