# Pawl

[![ci](https://github.com/ahmedashrafk13/pawl/actions/workflows/ci.yml/badge.svg)](https://github.com/ahmedashrafk13/pawl/actions/workflows/ci.yml)

A durable runtime for AI agents. Kill any process at any moment, and the agent
carries on from where it was, without repeating a finished model call or refunding
the same customer twice.

The control plane is TypeScript, the workers are Python, and Postgres is the only
thing that holds state. A pawl is the catch that stops a ratchet from slipping back.

![The run inspector: a worker died in the middle of a step, and another finished it](docs/dashboard.png)

## What an agent looks like

```python
@step("issue_refund", effect="transactional")
def issue_refund(ctx: StepContext, order_id: str, amount_cents: int) -> dict:
    ctx.tx.execute("UPDATE orders SET refunded = refunded + %s WHERE id = %s", (amount_cents, order_id))
    return {"refunded": amount_cents}


@step("send_email", effect="at_most_once")
def send_email(ctx: StepContext, to: str, body: str) -> None: ...


agent = Agent(
    model="claude-opus-5-6",
    system="You handle refund requests.",
    tools=[lookup_order, run_python, issue_refund, send_email],
    approval=lambda tool, args: "Approve this refund?" if tool == "issue_refund" else None,
)


@workflow("refund_agent")
async def refund_agent(ctx: Context, input: dict) -> str:
    return await agent.run(ctx, input["message"])
```

The loop is ordinary Python. Each model call and tool call is a recorded step. If
the worker dies, another one replays the function against the recorded results and
continues at the first thing that has not happened yet. Waiting three days for the
approval costs one row in a table.

`asyncio.gather`, `asyncio.sleep`, `asyncio.timeout` and `TaskGroup` all work and
are all durable, because workflows run on a deterministic event loop written for
this purpose.

## Every tool declares its side effects

Nobody can promise that a tool *runs* exactly once: a worker can die after calling
an API and before saying so. What can be promised is that the *effect* happens
once, if the runtime knows what kind of effect it is. So there is no default.

| `effect` | After a crash in mid-step | Guarantee |
|---|---|---|
| `none` | Run it again | Harmless |
| `transactional` | Run it again; the dedupe record committed with your write | Exactly once |
| `idempotent` | Run it again with the same key | Exactly once, if the service honours the key |
| `at_most_once` | Ask a `reconcile` probe, or a person | Never repeated blindly |

[docs/exactly-once.md](docs/exactly-once.md) covers the reasoning, including the one race that cannot be closed.

## Proof

[chaos/](chaos) starts real control planes, workers and a real Postgres, and kills
them. The judge is a payment provider and a mail gateway running outside the blast
radius. They write down everything that was done to them.

| Test | What happens | Result |
|---|---|---|
| Crash points | Control plane or worker killed just before or after each commit, and between acting and reporting | 38 of 38 recover to the exact expected result |
| Storm, three seeds | 120 runs on 2 control planes and 3 workers, with 138 random kills and 21 mass disconnects from the database | Every charge, credit and email happened once |
| Postgres crash | Immediate shutdown under load, twice, then recovery from the write-ahead log | Nothing lost, nothing doubled |
| Frozen worker | Suspended past its lease, replaced, then woken while it still believes it owns the step | Its late reports are refused |
| Lossy network | 65 responses cut off after the server had acted on the request | No attempt wasted, no worker down |
| Control group | A tool that lies about having no side effects | Caught acting twice, so the suite can see failures |

After each scenario the event log is checked in SQL for gaps and double outcomes,
and every finished history is replayed and must end the same way. These are the
results of one CI run, and every push runs it all again. The storm prints its seed
so its schedule can be repeated.

**It found a real bug.** A worker frozen while it was being handed a step could wake
up and act on a lease that had ended long before, when a probe had already said "not
sent" and another worker had sent the email. In 30 runs of the frozen-worker test, 7
sent an email twice. Workers now confirm the lease before starting such a step, and
the same 30 runs pass.

Replay has its own property test: 250 random concurrent programs per run, each
replayed in random slices and required to issue identical commands.

## What it costs

Every step is several committed transactions. Measured in CI with
`python -m bench.bench`, three times in a row on a shared two-thread GitHub runner:

| | |
|---|---|
| Overhead per step, median | 14 ms |
| Overhead per step, 95th percentile | 31 to 109 ms |
| Throughput, 2 workers | 50 to 94 steps per second |
| Rebuilding a 1,000-step run from scratch | 9 ms |

A model call takes seconds, so an agent does not notice. A high-volume pipeline of
tiny steps would, and should use something else.

## Try it

With Docker:

```
docker compose up --build
```

Open <http://localhost:7070>, enter the token `development-token-only`, and start a
run. No API key is needed: a scripted stand-in plays the model, so the demo is
deterministic. To use a real model, set these before starting:

| Provider | Variables |
|---|---|
| Claude | `PAWL_MODEL=claude-opus-5-6`, `ANTHROPIC_API_KEY` |
| OpenAI, Azure, vLLM, Ollama | `PAWL_MODEL=openai/NAME`, `OPENAI_API_KEY`, `OPENAI_BASE_URL` (ending in `/v1`) |

Some OpenAI reasoning models accept tools on this endpoint only with
`OPENAI_REASONING_EFFORT=none`.

Both agents have been run on a live `gpt-6-sol` deployment on Azure. The worker was
killed in the middle of a model call; another took over, asked for approval and
refunded the order once. A denied refund, a refund below the approval limit and the
analyst also ended correctly. That was a check by hand, not a benchmark of the model.

Without Docker you need Node 24, Python 3.11+ and the PostgreSQL 15+ binaries:

```
npm ci --prefix control-plane
python -m venv .venv                        # then activate it
pip install -e "worker[dev,claude]"
python -m pawl.sandbox.install              # 14 MB, checksum pinned
python scripts/dev_db.py start

node control-plane/src/main.ts              # terminal 1
pawl worker examples.refund_agent examples.analyst_graph   # terminal 2
```

Then break it. Start a refund, kill the worker while `run_python` is going, and
start it again. In the dashboard the interrupted attempt shows as a torn red
trace, and the retry continues beside it.

## What is in it

- **Replay** with stable concurrency, divergence detection, `ctx.patched` for
  changing code under running workflows, and `continue_as_new`.
- **Interrupts.** A workflow asks a question and stops using resources until
  someone answers, from the dashboard or the API.
- **Checkpoints and forks.** Branch a finished or running run at any event, edit
  that event's result, and see what would have happened. Earlier steps are kept.
- **State graphs** with reducers, parallel supersteps and loops
  ([example](examples/analyst_graph.py)), and a **tool-calling agent**
  ([example](examples/refund_agent.py)). Both are small layers over the same primitives.
- **A sandbox** for model-written code: CPython compiled to WebAssembly, with no
  network, no host files, and limits on time, memory, output and disk.
- **Child workflows, signals, timers, cancellation** with cleanup, retries with backoff.
- **A run inspector** with no build step, usable by keyboard and on a phone.

## Layout

| Path | |
|---|---|
| [control-plane/](control-plane) | Event log, queues, leases, scheduler, HTTP API |
| [worker/](worker) | SDK: replay loop, effects, agent, graph, sandbox |
| [chaos/](chaos) | Failure injection against real processes |
| [dashboard/](dashboard) | The run inspector |
| [examples/](examples) | A refund agent and a data analyst |
| [docs/architecture.md](docs/architecture.md) | Design, and what I would change at scale |

## Tests

```
npm test --prefix control-plane                      # engine and HTTP, needs the dev database
cd worker && pytest                                  # replay, agent, graph, sandbox
python -m pytest -c chaos/pytest.ini chaos -s        # everything above gets killed, repeatedly
python -m bench.bench                                # the numbers above, on your machine
```

`worker/tests/histories/` holds recorded histories of real runs. They are replayed
against the current code, so a change that would strand running workflows fails in CI.

## Limits

CI uses scripted models. The OpenAI adapter has been run against a live API, the
Claude one has not.

One Postgres primary bounds throughput. There is one API token and no
multi-tenancy. An agent's stored history grows with the square of its length.
Blocking (non-async) tools cannot be interrupted midway, only fenced off. If you need this in
production today, use [Temporal](https://temporal.io) or [DBOS](https://dbos.dev). I built Pawl to
understand what they have to get right.

MIT licensed.
