"""A customer-support agent that can move money.

    pawl worker examples.refund_agent
    pawl start refund_agent '{"message": "Order A-1002: the desk motor died. Refund me."}'

It shows the four kinds of tool side by side, and a person in the loop:

  lookup_order   none           a read; re-run freely
  run_python     none           model-written code in the WebAssembly sandbox
  issue_refund   transactional  commits with its dedupe record: exactly once
  send_email     at_most_once   cannot be undone or deduplicated: never blindly re-run

Refunds above $100 wait for approval. Set PAWL_MODEL to use a real model, such as
claude-opus-5-6 or openai/NAME. Without it a scripted stand-in plays the model, so the demo needs no key.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
from typing import Any

from examples import shop
from pawl import Context, NonRetryable, StepContext, step, workflow
from pawl.agent import Agent
from pawl.models import scripted
from pawl.sandbox import run_python as sandboxed

MODEL = os.environ.get("PAWL_MODEL", "scripted/refund")
APPROVAL_OVER_CENTS = 10_000

shop.setup()


@step("lookup_order", effect="none")
def lookup_order(ctx: StepContext, order_id: str) -> dict[str, Any]:
    """Look up an order: item, quantity, unit price in cents, status, and what was already refunded."""
    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(shop.DSN, row_factory=dict_row) as conn:
        order = conn.execute("SELECT * FROM shop_orders WHERE id = %s", (order_id,)).fetchone()
    if order is None:
        raise NonRetryable(f"no order {order_id}")
    return order


@step("run_python", effect="none", timeout_ms=180_000)
def run_python(ctx: StepContext, code: str) -> dict[str, Any]:
    """Run Python in an isolated sandbox with no network. Print the answer. Use it for any arithmetic."""
    out = sandboxed(code, timeout_s=10)
    return {key: out[key] for key in ("ok", "stdout", "stderr", "limit")}


@step("issue_refund", effect="transactional")
def issue_refund(ctx: StepContext, order_id: str, amount_cents: int, reason: str) -> dict[str, Any]:
    """Refund part or all of an order. Moves real money."""
    if amount_cents <= 0:
        raise NonRetryable("amount must be positive")
    # The limit is enforced here, in SQL, whatever the model or the approver said.
    row = ctx.tx.execute(
        "UPDATE shop_orders SET refunded_cents = refunded_cents + %s"
        " WHERE id = %s AND refunded_cents + %s <= quantity * unit_cents RETURNING refunded_cents",
        (amount_cents, order_id, amount_cents),
    ).fetchone()
    if row is None:
        raise NonRetryable("refund would exceed what the customer paid")
    refund = ctx.tx.execute(
        "INSERT INTO shop_refunds (order_id, amount_cents, reason) VALUES (%s, %s, %s) RETURNING id",
        (order_id, amount_cents, reason),
    ).fetchone()
    assert refund is not None
    return {"refund_id": refund[0], "amount_cents": amount_cents, "total_refunded_cents": row[0]}


@step("send_email", effect="at_most_once")
def send_email(ctx: StepContext, to: str, subject: str, body: str) -> dict[str, Any]:
    """Send an email to the customer. It cannot be unsent."""
    shop.deliver_mail({"to": to, "subject": subject, "body": body})
    return {"sent": True}


def needs_approval(tool: str, args: dict[str, Any]) -> str | None:
    if tool == "issue_refund" and args["amount_cents"] > APPROVAL_OVER_CENTS:
        return f"Refund ${args['amount_cents'] / 100:.2f} on order {args['order_id']}?"
    return None


agent = Agent(
    model=MODEL,
    system=(
        "You handle refund requests for a small shop. Look up the order before deciding anything. "
        "Refund only what was faulty, never more than was paid. Compute amounts with run_python. "
        "After a refund, email the customer. If a refund is denied, email them that a person will follow up. "
        "Finish with one sentence saying what you did."
    ),
    tools=[lookup_order, run_python, issue_refund, send_email],
    approval=needs_approval,
)


@workflow("refund_agent")
async def refund_agent(ctx: Context, input: dict[str, Any]) -> str:
    return await agent.run(ctx, input["message"])


# -- stand-in model ----------------------------------------------------------


def _results(messages: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Tool results so far, by tool name."""
    names, found = {}, {}
    for message in messages:
        for block in message["content"] if isinstance(message["content"], list) else []:
            if block["type"] == "tool_use":
                names[block["id"]] = block["name"]
            elif block["type"] == "tool_result":
                found[names[block["tool_use_id"]]] = block
    return found


@scripted("refund")
async def play_refund_model(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Plays the model's part for the demo. Picks tools from the conversation, like a model would."""
    await asyncio.sleep(0.6)
    done = _results(messages)

    def call(tool: str, say: str, **args: Any) -> list[dict[str, Any]]:
        return [
            {"type": "text", "text": say},
            {"type": "tool_use", "id": f"call_{len(messages)}", "name": tool, "input": args},
        ]

    request = messages[0]["content"]
    match = re.search(r"A-\d+", request)
    if match is None:
        return [{"type": "text", "text": "I need an order number to help with this."}]
    if "lookup_order" not in done:
        return call("lookup_order", "Let me look at the order first.", order_id=match[0])
    if done["lookup_order"].get("is_error"):
        return [{"type": "text", "text": f"I could not find order {match[0]}."}]
    order = json.loads(done["lookup_order"]["content"])
    faulty = 1 if "one " in request.lower() else order["quantity"]
    if "run_python" not in done:
        return call("run_python", "Working out the amount.", code=f"print({faulty} * {order['unit_cents']})")
    cents = int(json.loads(done["run_python"]["content"])["stdout"])
    if "issue_refund" not in done:
        return call(
            "issue_refund", "Issuing the refund.", order_id=order["id"], amount_cents=cents, reason=request[:200]
        )
    refunded = not done["issue_refund"].get("is_error")
    if "send_email" not in done:
        text = (
            f"We refunded ${cents / 100:.2f} for your {order['item'].lower()}."
            if refunded
            else "A colleague will follow up."
        )
        return call("send_email", "Telling the customer.", to=order["email"], subject=f"Order {order['id']}", body=text)
    outcome = f"Refunded ${cents / 100:.2f}" if refunded else "Did not refund"
    return [{"type": "text", "text": f"{outcome} on order {order['id']} and emailed {order['email']}."}]
