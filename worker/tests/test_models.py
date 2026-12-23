"""The OpenAI-compatible adapter, over real HTTP against a tiny server."""

import asyncio
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from pawl.errors import NonRetryable
from pawl.models import generate

TOOL = {"name": "add", "description": "Adds.", "input_schema": {"type": "object", "properties": {}}}


@pytest.fixture
def server(monkeypatch):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): ...

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["content-length"])))
            httpd.requests.append((self.path, self.headers["authorization"], body))
            status, reply = httpd.replies.pop(0)
            blob = json.dumps(reply).encode()
            self.send_response(status)
            self.send_header("content-length", str(len(blob)))
            self.end_headers()
            self.wfile.write(blob)

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    httpd.requests, httpd.replies = [], []
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    monkeypatch.setenv("OPENAI_BASE_URL", f"http://127.0.0.1:{httpd.server_port}/openai/v1/")
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    yield httpd
    httpd.shutdown()


def ask(messages, tools=()):
    return asyncio.run(generate.fn(None, "openai/some-model", "Be brief.", messages, list(tools)))


def answer(finish="stop", **message):
    return 200, {
        "model": "some-model-1",
        "choices": [{"finish_reason": finish, "message": {"role": "assistant", "content": None, **message}}],
        "usage": {"prompt_tokens": 7, "completion_tokens": 3},
    }


def call(arguments):
    return {"id": "c1", "type": "function", "function": {"name": "add", "arguments": arguments}}


def test_a_tool_call_round_trip(server):
    server.replies = [answer("tool_calls", tool_calls=[call('{"a": 1}')]), answer(content="Done.")]
    messages = [{"role": "user", "content": "Add one."}]
    first = ask(messages, [TOOL])
    assert first["stop_reason"] == "tool_use"
    assert first["content"] == [{"type": "tool_use", "id": "c1", "name": "add", "input": {"a": 1}}]

    result = {"type": "tool_result", "tool_use_id": "c1", "content": "too big", "is_error": True}
    messages += [{"role": "assistant", "content": first["content"]}, {"role": "user", "content": [result]}]
    second = ask(messages, [TOOL])
    assert (second["stop_reason"], second["content"]) == ("end_turn", [{"type": "text", "text": "Done."}])
    assert second["usage"] == {"input_tokens": 7, "output_tokens": 3}

    path, auth, body = server.requests[1]
    assert (path, auth) == ("/openai/v1/chat/completions", "Bearer test-key")
    assert body["tools"][0]["function"]["parameters"] == TOOL["input_schema"]
    assert body["messages"] == [
        {"role": "system", "content": "Be brief."},
        {"role": "user", "content": "Add one."},
        {"role": "assistant", "content": None, "tool_calls": [call('{"a": 1}')]},
        {"role": "tool", "tool_call_id": "c1", "content": "Error: too big"},
    ]


def test_reasoning_effort_is_sent_only_when_asked_for(server, monkeypatch):
    server.replies = [answer(content="a"), answer(content="b")]
    monkeypatch.delenv("OPENAI_REASONING_EFFORT", raising=False)
    ask([{"role": "user", "content": "x"}])
    monkeypatch.setenv("OPENAI_REASONING_EFFORT", "none")
    ask([{"role": "user", "content": "x"}])
    assert [body.get("reasoning_effort") for _, _, body in server.requests] == [None, "none"]


@pytest.mark.parametrize(
    ("reply", "stop"),
    [
        (answer("length", tool_calls=[call('{"a": ')]), "max_tokens"),
        (answer("content_filter"), "refusal"),
        (answer(refusal="No."), "refusal"),
        (answer("stop", tool_calls=[call("")]), "tool_use"),
    ],
)
def test_stop_reasons(server, reply, stop):
    server.replies = [reply]
    assert ask([{"role": "user", "content": "x"}])["stop_reason"] == stop


@pytest.mark.parametrize(("status", "retried"), [(429, True), (503, True), (401, False), (400, False)])
def test_only_passing_trouble_is_retried(server, status, retried):
    server.replies = [(status, {"error": "e"})]
    with pytest.raises(Exception) as caught:
        ask([{"role": "user", "content": "x"}])
    assert isinstance(caught.value, NonRetryable) is not retried
