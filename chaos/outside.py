"""The outside world: a payment provider and a mail gateway that never crash.

It is the judge of the suite. It runs in the test process, out of reach of the
fault injection, and writes down everything the runtime actually did to it.
"""

from __future__ import annotations

import json
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Outside:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.charge_requests: Counter[str] = Counter()  # every request, duplicates included
        self.charges: dict[str, str] = {}  # what was actually charged, by idempotency key
        self.emails: Counter[str] = Counter()  # no deduplication at all, like real mail
        self.mail_log: list[tuple[float, str, str]] = []  # when, which email, what happened
        self.naive: Counter[str] = Counter()
        outside = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: object) -> None: ...

            def answer(self, body: object) -> None:
                blob = json.dumps(body).encode()
                self.send_response(200)
                self.send_header("content-length", str(len(blob)))
                self.end_headers()
                self.wfile.write(blob)

            def do_GET(self) -> None:
                ref = self.path.removeprefix("/email/")
                with outside.lock:
                    outside.mail_log.append((time.monotonic(), ref, f"probed: {outside.emails[ref]} sent"))
                    self.answer({"sent": outside.emails[ref]})

            def do_POST(self) -> None:
                body = json.loads(self.rfile.read(int(self.headers["content-length"])))
                with outside.lock:
                    if self.path == "/charge":
                        outside.charge_requests[body["key"]] += 1
                        outside.charges.setdefault(body["key"], body["ref"])
                    elif self.path == "/email":
                        outside.emails[body["ref"]] += 1
                        outside.mail_log.append((time.monotonic(), body["ref"], f"sent by attempt {body['attempt']}"))
                    elif self.path == "/naive":
                        outside.naive[body["ref"]] += 1
                self.answer({"ok": True})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.server.handle_error = lambda *_: None  # type: ignore[method-assign]  # clients die mid-request here
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
