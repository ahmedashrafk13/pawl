"""Language model calls, as a durable step.

The model's reply is recorded in the run's history. After a crash the agent
resumes with the reply it already paid for; replay never calls the API.

Three kinds of model name:

  claude-...      the Anthropic API
  openai/NAME     any server that speaks OpenAI chat completions (OpenAI, Azure,
                  vLLM, Ollama), at $OPENAI_BASE_URL with $OPENAI_API_KEY
  scripted/NAME   a stand-in function, for tests and keyless demos

Messages are kept in Anthropic's content-block format whichever one is used.
"""

from __future__ import annotations

import inspect
import json
import os
from collections.abc import Callable
from typing import Any

import httpx

from .context import StepContext
from .errors import NonRetryable
from .registry import Retry, step

Reply = dict[str, Any]
_scripted: dict[str, Callable[[list[dict[str, Any]]], Any]] = {}


def scripted(name: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Registers a stand-in model, used as ``model="scripted/NAME"``.

    It gets the message list and returns content blocks. Meant for tests and for
    running the examples without an API key.
    """

    def register(fn: Callable[..., Any]) -> Callable[..., Any]:
        _scripted[name] = fn
        return fn

    return register


@step(
    "llm.generate",
    effect="none",
    retry=Retry(max_attempts=6, backoff_ms=1_000, max_backoff_ms=60_000),
    lease_ms=15_000,
    timeout_ms=600_000,
)
async def generate(
    ctx: StepContext,
    model: str,
    system: str,
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]],
    max_tokens: int = 16_000,
    effort: str = "medium",
) -> Reply:
    """One model turn."""
    if model.startswith("scripted/"):
        content = _scripted[model.removeprefix("scripted/")](messages)
        if inspect.isawaitable(content):
            content = await content
        wants_tool = any(block["type"] == "tool_use" for block in content)
        return {
            "model": model,
            "content": content,
            "stop_reason": "tool_use" if wants_tool else "end_turn",
            "usage": {},
        }
    if model.startswith("openai/"):
        return await _openai(model.removeprefix("openai/"), system, messages, tools, max_tokens)
    return await _claude(model, system, messages, tools, max_tokens, effort)


async def _claude(
    model: str, system: str, messages: list[dict[str, Any]], tools: list[dict[str, Any]], max_tokens: int, effort: str
) -> Reply:
    try:
        import anthropic
    except ImportError as exc:
        raise NonRetryable("calling Claude needs the anthropic package: pip install 'pawl[claude]'") from exc
    try:
        # Resolves ANTHROPIC_API_KEY or an `ant auth login` profile.
        async with anthropic.AsyncAnthropic() as client:
            response = await client.beta.messages.create(
                model=model,
                max_tokens=max_tokens,
                system=system,
                messages=messages,
                tools=tools,
                output_config={"effort": effort},
                cache_control={"type": "ephemeral"},
                betas=["server-side-fallback-2026-07-01"],
                fallbacks="default",
            )
    except (anthropic.RateLimitError, anthropic.APIConnectionError):
        raise  # retried by the control plane, with backoff
    except anthropic.APIStatusError as exc:
        if exc.status_code >= 500 or exc.status_code in (408, 409):
            raise
        raise NonRetryable(f"{exc.status_code}: {exc.message}") from exc
    except anthropic.AnthropicError as exc:
        raise NonRetryable(str(exc)) from exc
    reply = response.to_dict()
    # Content blocks are stored untouched: thinking blocks must go back to the
    # API exactly as they came.
    return {key: reply.get(key) for key in ("model", "content", "stop_reason", "usage")}


async def _openai(
    model: str, system: str, messages: list[dict[str, Any]], tools: list[dict[str, Any]], max_tokens: int
) -> Reply:
    body: dict[str, Any] = {
        "model": model,
        "messages": [{"role": "system", "content": system}, *_to_openai(messages)],
        "max_completion_tokens": max_tokens,
    }
    if effort := os.environ.get("OPENAI_REASONING_EFFORT"):
        # Only on request: many compatible servers do not know the field, and some
        # OpenAI models take tools on this endpoint only when it is "none".
        body["reasoning_effort"] = effort
    if tools:
        body["tools"] = [
            {
                "type": "function",
                "function": {
                    "name": tool["name"],
                    "description": tool.get("description", ""),
                    "parameters": tool["input_schema"],
                },
            }
            for tool in tools
        ]
    url = os.environ.get("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")
    key = os.environ.get("OPENAI_API_KEY", "")
    async with httpx.AsyncClient(timeout=httpx.Timeout(10.0, read=590.0)) as client:
        response = await client.post(
            f"{url}/chat/completions", json=body, headers={"authorization": f"Bearer {key}"} if key else {}
        )
    if response.status_code >= 400:
        message = f"{response.status_code}: {response.text[:2000]}"
        if response.status_code >= 500 or response.status_code in (408, 409, 429):
            raise RuntimeError(message)  # retried by the control plane, with backoff
        raise NonRetryable(message)
    return _from_openai(response.json())


def _to_openai(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for message in messages:
        content = message["content"]
        blocks = [{"type": "text", "text": content}] if isinstance(content, str) else content
        text = "".join(block["text"] for block in blocks if block["type"] == "text")
        if message["role"] == "assistant":
            calls = [
                {
                    "id": block["id"],
                    "type": "function",
                    "function": {"name": block["name"], "arguments": json.dumps(block["input"])},
                }
                for block in blocks
                if block["type"] == "tool_use"
            ]
            out.append({"role": "assistant", "content": text or None, **({"tool_calls": calls} if calls else {})})
            continue
        for block in blocks:
            if block["type"] == "tool_result":
                # This format has no error flag, so say it in words.
                prefix = "Error: " if block.get("is_error") else ""
                out.append({"role": "tool", "tool_call_id": block["tool_use_id"], "content": prefix + block["content"]})
        if text:
            out.append({"role": "user", "content": text})
    return out


def _from_openai(reply: dict[str, Any]) -> Reply:
    choice = reply["choices"][0]
    message = choice["message"]
    if choice["finish_reason"] == "length":
        message = {**message, "tool_calls": None}  # possibly cut off in the middle of its arguments
    content: list[dict[str, Any]] = []
    if text := message.get("content"):
        content.append({"type": "text", "text": text})
    for call in message.get("tool_calls") or []:
        function = call["function"]
        # Malformed arguments raise here, and the step is retried.
        arguments = json.loads(function["arguments"] or "{}")
        content.append({"type": "tool_use", "id": call["id"], "name": function["name"], "input": arguments})
    reasons = {"stop": "end_turn", "tool_calls": "tool_use", "length": "max_tokens", "content_filter": "refusal"}
    stop = reasons.get(choice["finish_reason"], choice["finish_reason"])
    if message.get("refusal"):
        stop = "refusal"
    elif stop == "end_turn" and message.get("tool_calls"):
        stop = "tool_use"  # some servers say "stop" even when they call a tool
    usage = reply.get("usage") or {}
    return {
        "model": reply.get("model"),
        "content": content,
        "stop_reason": stop,
        "usage": {"input_tokens": usage.get("prompt_tokens"), "output_tokens": usage.get("completion_tokens")},
    }
