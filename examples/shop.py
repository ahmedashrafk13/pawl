"""The shop the refund agent works for: a few tables and a mailbox."""

from __future__ import annotations

import json
import os
from pathlib import Path

import psycopg

# The worker reads the same variable to find the database for transactional steps.
DSN = os.environ.setdefault("PAWL_EFFECTS_DSN", "postgres://postgres@127.0.0.1:5544/pawl")
MAILBOX = Path(os.environ.get("SHOP_MAILBOX", Path(__file__).parent.parent / ".run" / "mailbox.jsonl"))

ORDERS = [
    ("A-1001", "maya@example.com", "Desk lamp", 2, 4500, "delivered, one arrived broken"),
    ("A-1002", "jon@example.com", "Standing desk", 1, 64900, "delivered, motor failed on day 3"),
    ("A-1003", "ines@example.com", "Notebook", 10, 700, "delivered"),
    # A bad batch of desks. An order can only be refunded once, so repeated demo
    # runs need fresh ones.
    *[(f"A-{n}", "jon@example.com", "Standing desk", 1, 64900, "delivered, motor failed") for n in range(2000, 2500)],
]


def setup() -> None:
    with psycopg.connect(DSN) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(7295553)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS shop_orders (id text PRIMARY KEY, email text, item text, quantity int,"
            " unit_cents int, status text, refunded_cents int NOT NULL DEFAULT 0)"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS shop_refunds (id bigserial PRIMARY KEY, order_id text REFERENCES shop_orders,"
            " amount_cents int, reason text, created_at timestamptz DEFAULT now())"
        )
        conn.cursor().executemany(
            "INSERT INTO shop_orders (id, email, item, quantity, unit_cents, status) VALUES (%s,%s,%s,%s,%s,%s)"
            " ON CONFLICT DO NOTHING",
            ORDERS,
        )


def deliver_mail(message: dict[str, str]) -> None:
    MAILBOX.parent.mkdir(parents=True, exist_ok=True)
    with MAILBOX.open("a", encoding="utf-8") as box:
        box.write(json.dumps(message) + "\n")
