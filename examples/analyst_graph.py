"""A data analyst that writes code, runs it, and fixes its own mistakes.

    pawl worker examples.analyst_graph
    pawl start analyst '{"question": "Which region grew fastest?"}'

A state graph with a loop: write -> run -> (failed? write again) -> two reviewers
in parallel -> report. Every superstep is a checkpoint you can open in the
dashboard and fork from.
"""

from __future__ import annotations

import asyncio
import operator
import os
from typing import Any

from pawl import Context, StepContext, step, workflow
from pawl.graph import END, START, StateGraph
from pawl.models import generate, scripted
from pawl.sandbox import run_python

MODEL = os.environ.get("PAWL_MODEL", "scripted/analyst")
SALES = "region,q1,q2\nnorth,120,138\nsouth,95,133\neast,210,205\nwest,60,75\n"
MAX_TRIES = 4

graph = StateGraph(reducers={"reviews": operator.add})


@step("analyst.execute", effect="none", timeout_ms=180_000)
def execute(ctx: StepContext, code: str) -> dict[str, Any]:
    out = run_python(code, {"sales.csv": SALES})
    return {key: out[key] for key in ("ok", "stdout", "stderr", "limit")}


async def ask(ctx: Context, role: str, prompt: str) -> str:
    reply = await ctx.step(generate, model=MODEL, system=role, messages=[{"role": "user", "content": prompt}], tools=[])
    text = "".join(block["text"] for block in reply["content"] if block["type"] == "text").strip()
    return text.removeprefix("```python").removeprefix("```").removesuffix("```").strip()


@graph.node("write")
async def write(ctx: Context, state: dict[str, Any]) -> dict[str, Any]:
    prompt = f"Question: {state['question']}\nData: sales.csv with columns region,q1,q2."
    if error := state.get("error"):
        prompt += f"\nYour last program:\n{state['code']}\nfailed with:\n{error}\nFix it."
    role = "Write a short Python program, standard library only, that prints the answer. Reply with code only."
    return {"code": await ask(ctx, role, prompt), "tries": state.get("tries", 0) + 1}


@graph.node("run")
async def run(ctx: Context, state: dict[str, Any]) -> dict[str, Any]:
    out = await ctx.step(execute, code=state["code"])
    return (
        {"answer": out["stdout"].strip(), "error": None}
        if out["ok"]
        else {"error": out["stderr"][-1500:] or out["limit"]}
    )


@graph.node("check_method")
async def check_method(ctx: Context, state: dict[str, Any]) -> dict[str, Any]:
    return {"reviews": [await ask(ctx, "Review the method in one sentence.", state["code"])]}


@graph.node("check_answer")
async def check_answer(ctx: Context, state: dict[str, Any]) -> dict[str, Any]:
    prompt = f"{state['question']}\nAnswer: {state['answer']}"
    return {"reviews": [await ask(ctx, "Say in one sentence whether this answers the question.", prompt)]}


@graph.node("report")
async def report(ctx: Context, state: dict[str, Any]) -> dict[str, Any]:
    return {"report": f"{state['answer']} (after {state['tries']} tries; reviews: {' '.join(state['reviews'])})"}


graph.edge(START, "write")
graph.edge("write", "run")
graph.route(
    "run",
    lambda s: ["check_method", "check_answer"] if not s["error"] else ("write" if s["tries"] < MAX_TRIES else END),
)
graph.edge("check_method", "report")
graph.edge("check_answer", "report")
graph.edge("report", END)


@workflow("analyst")
async def analyst(ctx: Context, input: dict[str, Any]) -> dict[str, Any]:
    return await graph.run(ctx, input)


@scripted("analyst")
async def play_analyst_model(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Stand-in model. Its first program has a real bug, which the sandbox reports back."""
    await asyncio.sleep(0.5)
    prompt = messages[0]["content"]
    program = (
        "import csv\n"
        "rows = list(csv.DictReader(open('sales.csv')))\n"
        "growth = {r['region']: {expr} for r in rows}\n"
        "best = max(growth, key=growth.get)\n"
        "print(f'{best} grew fastest, by {growth[best]:.0%}')"
    )
    if "Fix it." in prompt:
        text = program.replace("{expr}", "int(r['q2']) / int(r['q1']) - 1")
    elif "sales.csv with columns" in prompt:
        text = program.replace("{expr}", "r['q2'] / r['q1'] - 1")
    elif "Answer:" in prompt:
        text = "Yes, it names one region and its growth."
    else:
        text = "Relative growth from q1 to q2 is the right measure."
    return [{"type": "text", "text": text}]
