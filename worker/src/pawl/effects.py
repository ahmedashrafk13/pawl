"""Exactly-once effects for tools that write to a SQL database.

The tool's writes and a row in ``pawl_effects`` keyed by the step's idempotency
key commit in one transaction, in the tool's own database. A second attempt
finds the row and returns the recorded result without running the tool. If the
first attempt is somehow still running, the second blocks on the primary key
until the first commits or rolls back, so even two live workers cannot both
apply the effect.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import psycopg

from .faults import fault
from .serde import dumps, loads

_LOCK = 7_295_552


def ensure_table(dsn: str) -> None:
    with psycopg.connect(dsn) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (_LOCK,))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS pawl_effects ("
            " key text PRIMARY KEY, result text, applied_at timestamptz NOT NULL DEFAULT now())"
        )


def run_once(dsn: str, key: str, fn: Callable[[psycopg.Connection[Any]], Any]) -> Any:
    with psycopg.connect(dsn, connect_timeout=10) as conn:
        claimed = conn.execute(
            "INSERT INTO pawl_effects (key) VALUES (%s) ON CONFLICT DO NOTHING RETURNING key", (key,)
        ).fetchone()
        if claimed is None:
            row = conn.execute("SELECT result FROM pawl_effects WHERE key = %s", (key,)).fetchone()
            assert row is not None
            return loads(row[0])
        result = fn(conn)
        conn.execute("UPDATE pawl_effects SET result = %s WHERE key = %s", (dumps(result), key))
        fault("effect.before_commit")
        conn.commit()
        fault("effect.after_commit")
        return result
