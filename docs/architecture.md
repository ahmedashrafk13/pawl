# Architecture

Pawl has three parts: a Postgres database, any number of control planes
(TypeScript) and any number of workers (Python). Only Postgres holds state.
Everything else can be killed at any moment.

```mermaid
flowchart LR
  client["Client, dashboard"] -->|HTTP| cp1
  subgraph planes["Control planes (stateless, no leader)"]
    cp1["API"] --- sched["Scheduler loop"]
  end
  cp1 <-->|"one transaction per change"| pg[("Postgres: event log and queues")]
  sched <--> pg
  subgraph workers["Workers"]
    wf["Workflow code, replayed"]
    st["Steps: tools, model calls"]
    sb["WebAssembly sandbox"]
  end
  wf -->|"long poll, commands"| cp1
  st -->|"long poll, results, heartbeats"| cp1
  st --> sb
```

## The event log is the run

A run is an append-only list of events. There are three kinds:

| Kind | Examples | Written by |
|---|---|---|
| Things that happened | `StepCompleted`, `TimerFired`, `InterruptResolved`, `SignalReceived` | the control plane |
| Commands the workflow issued | `StepScheduled`, `TimerStarted`, `InterruptRaised`, `ChildStarted`, `CheckpointRecorded` | a worker, through the control plane |
| The ending | `RunCompleted`, `RunFailed`, `RunCancelled`, `RunContinued` | a worker, or an operator |

The other tables (`steps`, `timers`, `interrupts`, scheduling columns on `runs`)
are work queues derived from the log and updated in the same transaction. There
is no message broker to disagree with the database.

Every change to a run goes through one function, `withRun`: lock the run's row,
change things, write, commit. A transaction never locks a second existing run.
Messages between runs (a child finished, a parent was cancelled) go through an
outbox table. With at most one run lock per transaction, parents and children
cannot deadlock.

Unique indexes back this up. Postgres itself rejects a second outcome for a
command or a second ending for a run, so an engine bug would abort a
transaction instead of corrupting a history.

## Replay

Workers do not store workflow state. They rebuild it by running the workflow
function against the recorded events, on a custom asyncio event loop
([replay.py](../worker/src/pawl/replay.py)) with no I/O and no clock. The loop
applies one event, runs every callback that becomes ready, then applies the next.
So the code's behaviour depends only on the order of events. How they were
batched, which worker runs it and how often it was replayed make no difference.
A property test checks this against 250 random concurrent programs per run.

Because it is a real event loop, normal Python works: `asyncio.gather` runs
steps in parallel, `asyncio.sleep(86400)` is a timer that survives restarts, and
`asyncio.timeout` cancels the steps it encloses.

Details that matter:

- **Stable task hashes.** asyncio keeps tasks in sets, which iterate in hash
  order, and the default hash is a memory address. `TaskGroup` would cancel its
  children in a different order in each process. Tasks here hash by creation order.
- **Divergence cannot be swallowed.** `NonDeterminismError` is a `BaseException`,
  so `except Exception` in workflow code does not hide it. The run is parked with
  the reason and retried with backoff until a fixed worker is deployed. It is not failed.
- **Replay is usually skipped.** A worker keeps recent runs in memory and tells the
  server how far it has read, so it only receives new events. If the copy is
  missing or out of date, it falls back to full replay. The cache is never
  needed for correctness.
- **Payloads are opaque text.** The control plane never parses user data.
  JavaScript would round large integers, and `jsonb` would reorder keys.

## Delivering work

A worker makes up a random token and long-polls with it. The control plane marks
one ready row as leased to that token (`FOR UPDATE SKIP LOCKED`), commits, and
answers. The token then does three jobs:

1. **Lost answers.** The worker polls again with the same token and gets the same
   work. A dropped response does not cost an attempt.
2. **Duplicate reports.** Reporting a result twice with one token records it once.
3. **Fencing.** When work is handed to someone else the token changes, and the
   previous holder's reports are refused.

Workers also hold themselves to the lease by their own clock. If heartbeats stop
getting through, a worker drops the step when the lease ends, without waiting to be told.

`LISTEN/NOTIFY` makes delivery fast, but it is only a hint. The scheduler
announces ready work again on every tick, so a lost notification costs
milliseconds and nothing else.

## Scheduling without a leader

Every control plane runs the same loop: fire due timers, expire leases, deliver
the outbox. Candidates are read without locks and checked again under the run
lock, so two schedulers picking the same row is harmless. There is no leader
election to get wrong.

## Forking

`fork(run, at_seq)` copies a prefix of the log into a new run, optionally with
the last event's result replaced. Steps that finished before the cut are not run
again, because their results are in the copied log. Steps in flight at the cut
are scheduled afresh under new idempotency keys. This gives you "what if the
model had answered differently?" without paying for the first nine turns again.

## Limits, and what I would change at scale

- **One Postgres.** Throughput is bounded by commits per second on a single
  primary. The next step is to shard by run id. No transaction spans two
  unrelated runs, so the model allows it.
- **`NOTIFY` serialises commits** across the whole database. Under heavy load I
  would drop it and rely on polling.
- **An agent's history grows quadratically**, because each model call stores the
  whole conversation as its input. `continue_as_new` bounds the number of events.
  Large transcripts should live in object storage, with a reference in the log.
  Payloads are capped at 1 MiB to make this fail early.
- **Plain (non-async) steps cannot be interrupted.** Python has no safe way to stop
  a thread. After cancellation the function runs on, its result is refused, and it
  can check `ctx.cancelled`.
- **No multi-tenancy.** One API token grants everything.
