"""Real processes, real Postgres, and tools to hurt them."""

from __future__ import annotations

import contextlib
import json
import os
import random
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import psycopg

from chaos import workload
from chaos.outside import Outside
from pawl import Client, PawlError, replay
from pawl.registry import WORKFLOWS

ROOT = Path(__file__).resolve().parent.parent
# Several pytest processes can run side by side, each in its own slot.
SLOT = int(os.environ.get("CHAOS_SLOT", "0"))
PG_PORT = 5550 + SLOT
HTTP_PORT = 7100 + 10 * SLOT
PG_ENV = {**os.environ, "PAWL_PG_PORT": str(PG_PORT), "PAWL_PG_DATA": str(ROOT / f".pgdata-chaos-{SLOT}")}

# Checked against the raw event log, independently of the engine's own logic.
LOG_RULES = {
    "gap in history": "SELECT run_id FROM events GROUP BY run_id HAVING max(seq) <> count(*) OR min(seq) <> 1",
    "head out of step": "SELECT id FROM runs r WHERE last_seq <> (SELECT max(seq) FROM events WHERE run_id = r.id)",
    "command resolved twice": """SELECT run_id FROM events
        WHERE type IN ('StepCompleted','StepFailed','TimerFired','InterruptResolved','ChildCompleted','ChildFailed')
        GROUP BY run_id, cmd_id HAVING count(*) > 1""",
    "outcome without command": """SELECT e.run_id FROM events e
        WHERE type IN ('StepCompleted','TimerFired','ChildCompleted') AND NOT EXISTS
            (SELECT 1 FROM events c WHERE c.run_id = e.run_id AND c.cmd_id = e.cmd_id AND c.seq < e.seq)""",
    "closed twice": """SELECT run_id FROM events WHERE type IN ('RunCompleted','RunFailed','RunCancelled')
        GROUP BY run_id HAVING count(*) > 1""",
    "time ran backwards": """SELECT run_id FROM
        (SELECT run_id, ts < lag(ts) OVER (PARTITION BY run_id ORDER BY seq) AS bad FROM events) t WHERE bad""",
    "work left behind": """SELECT s.run_id FROM steps s JOIN runs r ON r.id = s.run_id
        WHERE r.status <> 'running' AND s.status IN ('ready','leased','unknown')""",
}


def postgres(command: str) -> None:
    script = str(ROOT / "scripts/dev_db.py")
    code = f"import runpy, sys; sys.argv = ['dev_db', '{command}']; runpy.run_path({script!r}, run_name='__main__')"
    if command == "crash":  # no checkpoint, no goodbye: recovery has to come from the WAL
        code = f"import sys; sys.path.insert(0, {str(ROOT / 'scripts')!r}); import dev_db; dev_db.stop('immediate')"
    subprocess.run([sys.executable, "-c", code], env=PG_ENV, check=True, stdout=subprocess.DEVNULL)


class Process:
    """A process that is started again whenever it dies, like under systemd or Kubernetes."""

    def __init__(self, name: str, args: list[str], env: dict[str, str], log: Path) -> None:
        self.name, self.args, self.env, self.log = name, args, env, log
        self.restarts = -1
        self.wanted = True
        self.child: subprocess.Popen[bytes] | None = None
        self.next_faults = ""
        self.thread = threading.Thread(target=self._supervise, daemon=True)
        self.thread.start()

    def _supervise(self) -> None:
        while self.wanted:
            env = {**os.environ, **self.env, "PAWL_FAULTS": self.next_faults}
            self.next_faults = ""
            with self.log.open("ab") as log:
                self.child = subprocess.Popen(self.args, env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
            self.restarts += 1
            self.child.wait()
            time.sleep(0.05)

    def kill(self) -> None:
        """SIGKILL, or TerminateProcess on Windows. The process gets no say."""
        with contextlib.suppress(OSError):
            if self.child:
                self.child.kill()

    def rearm(self, faults: str) -> None:
        """Restarts the process with a crash point set."""
        self.next_faults = faults
        self.kill()

    def stop(self) -> None:
        self.wanted = False
        self.kill()
        self.thread.join(timeout=10)
        self.kill()


class Cluster:
    def __init__(
        self, tmp: Path, *, planes: int = 1, workers: int = 1, worker_url: str | None = None, linger: float = 0
    ) -> None:
        self.outside = Outside()
        name = uuid.uuid4().hex[:8]
        server = f"postgres://postgres@127.0.0.1:{PG_PORT}"
        self.admin, self.dsn, self.shop = f"{server}/pawl", f"{server}/chaos_{name}", f"{server}/shop_{name}"
        with psycopg.connect(self.admin, autocommit=True) as conn:
            conn.execute(f"CREATE DATABASE chaos_{name}")  # type: ignore[arg-type]
            # The tools' data lives in a different database from the runtime's.
            conn.execute(f"CREATE DATABASE shop_{name}")  # type: ignore[arg-type]
        with psycopg.connect(self.shop) as conn:
            conn.execute("CREATE TABLE ledger (ref text, amount int)")
            conn.execute("CREATE TABLE balance (total bigint)")
            conn.execute("INSERT INTO balance VALUES (0)")
        self.urls = [f"http://127.0.0.1:{HTTP_PORT + i}" for i in range(planes)]
        self.planes = [
            Process(
                f"plane{i}",
                ["node", str(ROOT / "control-plane/src/main.ts")],
                {
                    "DATABASE_URL": self.dsn,
                    "PAWL_PORT": str(HTTP_PORT + i),
                    "PAWL_TICK_MS": "50",
                    "PAWL_TASK_LEASE_MS": "2500",
                    "PAWL_DB_POOL": "6",
                },
                tmp / f"plane{i}.log",
            )
            for i in range(planes)
        ]
        self.wait_until_up()
        env = {
            "CHAOS_OUTSIDE": self.outside.url,
            "PAWL_EFFECTS_DSN": self.shop,
            "PYTHONPATH": str(ROOT),
            "CHAOS_LINGER": str(linger),
        }
        url = worker_url or ",".join(self.urls)
        self.workers = [
            Process(
                f"worker{i}",
                [sys.executable, "-m", "pawl.cli", "--url", url, "worker", "chaos.workload", "--concurrency", "4"],
                env,
                tmp / f"worker{i}.log",
            )
            for i in range(workers)
        ]
        self.clients = [Client(u) for u in self.urls]
        self.expected: dict[str, dict[str, Any]] = {}
        self._helping = threading.Event()
        self._helper = threading.Thread(target=self._be_the_human, daemon=True)
        self._helper.start()

    def close(self) -> None:
        self._helping.set()
        self._helper.join(timeout=15)
        for process in [*self.workers, *self.planes]:
            process.stop()
        self.outside.close()

    def wait_until_up(self, timeout: float = 60) -> None:
        deadline = time.monotonic() + timeout
        for url in self.urls:
            while True:
                with contextlib.suppress(httpx.TransportError):
                    if httpx.get(f"{url}/healthz", timeout=2).status_code == 200:
                        break
                assert time.monotonic() < deadline, f"{url} did not come up"
                time.sleep(0.05)

    def insist(self, fn: Callable[[Client], Any], timeout: float = 90) -> Any:
        """Calls until a control plane gives a definite answer, as a careful client would."""
        deadline = time.monotonic() + timeout
        while True:
            try:
                return fn(random.choice(self.clients))
            except httpx.TransportError:
                pass
            except PawlError as exc:
                if not str(exc).startswith("503"):
                    raise
            assert time.monotonic() < deadline, "control plane unreachable"
            time.sleep(0.05)

    # -- load ----------------------------------------------------------------

    def start(self, amount: int = 7) -> str:
        ref = uuid.uuid4().hex[:12]
        run = self.insist(lambda c: c.start("chaos.gauntlet", {"ref": ref, "amount": amount}, idempotency_key=ref))
        self.insist(lambda c: c.signal(run, "go", ref, dedupe_key="go"))
        self.expected[run] = {
            "ref": ref, "paid": ["charged", amount], "mailed": "sent", "answer": {"ok": ref}, "go": ref,
        }  # fmt: skip
        return run

    def _be_the_human(self) -> None:
        while not self._helping.wait(0.1):
            with contextlib.suppress(httpx.TransportError, PawlError):
                client = random.choice(self.clients)
                for question in client.interrupts():
                    if question["kind"] == "workflow":
                        client.resolve(question, {"ok": question["payload"]["ref"]})

    def finish(self, timeout: float = 90) -> None:
        """Waits for every run, then checks the results, the world and the log."""
        deadline = time.monotonic() + timeout
        for run, expected in self.expected.items():
            while True:
                try:
                    result = self.insist(lambda c, run=run: c.result(run, timeout=5))
                    break
                except TimeoutError:
                    assert time.monotonic() < deadline, f"{run} is stuck: {self.explain(run)}"
            assert result == expected
        self.verify()

    # -- judgement -----------------------------------------------------------

    def verify(self) -> None:
        refs = {e["ref"]: e["paid"][1] for e in self.expected.values()}
        out = self.outside
        assert sorted(out.charges.values()) == sorted(refs), "each customer is charged exactly once"
        doubled = {ref for ref, count in out.emails.items() if count > 1}
        story = [(round(when, 2), what) for when, ref, what in out.mail_log if ref in doubled]
        assert out.emails == dict.fromkeys(refs, 1), f"each email is sent exactly once: {story}"
        with psycopg.connect(self.shop) as conn:
            ledger = conn.execute("SELECT ref, amount FROM ledger ORDER BY ref").fetchall()
            total = conn.execute("SELECT total FROM balance").fetchone()
        assert ledger == sorted(refs.items()), "each credit is applied exactly once"
        assert total == (sum(refs.values()),)
        with psycopg.connect(self.dsn) as conn:
            for rule, query in LOG_RULES.items():
                assert conn.execute(query).fetchall() == [], rule  # type: ignore[arg-type]
            runs = conn.execute("SELECT id, workflow FROM runs WHERE status <> 'running'").fetchall()
        for run, name in runs:
            history = self.insist(lambda c, run=run: c.history(run))
            (closing,) = replay(history, WORKFLOWS[name])
            assert closing["type"] == "complete" and closing["payload"] == history[-1]["payload"]

    def attempts(self) -> dict[str, int]:
        with psycopg.connect(self.dsn) as conn:
            return dict(
                conn.execute("SELECT coalesce(outcome, 'open'), count(*) FROM step_attempts GROUP BY 1").fetchall()
            )

    def explain(self, run: str) -> str:
        with psycopg.connect(self.dsn) as conn:
            head = conn.execute(
                "SELECT status, task_state, task_failures, task_error, last_seq FROM runs WHERE id = %s", (run,)
            ).fetchone()
            steps = conn.execute("SELECT name, status, mode, attempt FROM steps WHERE run_id = %s", (run,)).fetchall()
        return json.dumps([head, steps], default=str)


assert workload  # importing it registers the workflows that verify() replays
