"""A network that delivers requests and then loses the answers."""

from __future__ import annotations

import contextlib
import random
import socket
import threading

from chaos import harness


class LossyProxy:
    """TCP proxy. With probability ``loss`` it forwards a request, lets the server
    act on it, and cuts the line before the response gets back."""

    def __init__(self, target: int, loss: float, seed: int) -> None:
        self.target, self.loss, self.rng, self.cut = target, loss, random.Random(seed), 0
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(client,), daemon=True).start()

    def _serve(self, client: socket.socket) -> None:
        try:
            server = socket.create_connection(("127.0.0.1", self.target))
        except OSError:
            client.close()
            return
        threading.Thread(target=self._pump, args=(client, server, False), daemon=True).start()
        self._pump(server, client, True)

    def _pump(self, source: socket.socket, sink: socket.socket, lossy: bool) -> None:
        try:
            while data := source.recv(65536):
                if lossy and self.rng.random() < self.loss:
                    self.cut += 1
                    break
                sink.sendall(data)
        except OSError:
            pass
        for s in (source, sink):
            with contextlib.suppress(OSError):
                s.shutdown(socket.SHUT_RDWR)
            s.close()


def test_lost_responses(cluster):
    proxy = LossyProxy(harness.HTTP_PORT, loss=0.2, seed=1)
    c = cluster(workers=2, worker_url=f"http://127.0.0.1:{proxy.port}")
    for _ in range(12):
        c.start()
    c.finish()
    assert proxy.cut > 20, "the proxy hardly lost anything"
    assert [w.restarts for w in c.workers] == [0, 0], "a dropped connection must not take a worker down"
    print(f"{proxy.cut} responses lost, step attempts: {c.attempts()}")
