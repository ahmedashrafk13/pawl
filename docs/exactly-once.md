# What "exactly once" means here

No system can guarantee that a tool *runs* exactly once. If a worker dies after
calling an API and before saying so, nobody can tell from the inside whether the
call happened. Retrying risks doing it twice, and not retrying risks not doing it
at all.

What can be guaranteed is that the *effect* happens once, provided the runtime
knows what kind of effect it is dealing with. So every step has to declare one.
There is no default.

| `effect` | When a worker is lost mid-step | Result | What it relies on |
|---|---|---|---|
| `none` | Run it again | Harmless | It really has no side effects |
| `transactional` | Run it again; the second attempt finds the first one's record | Effect happens **exactly once** | The tool writes through `ctx.tx` |
| `idempotent` | Run it again with the same key | Effect happens **exactly once** | The remote service honours the key |
| `at_most_once` with `reconcile` | Ask the outside world, then decide | **Exactly once**, if the probe is truthful | See the caveat below |
| `at_most_once` | Stop and ask a person | **Never twice** | A person can find out |

A step's outcome is recorded in history exactly once in all five cases, and
workflow code never sees two results for one step.

## Transactional

The tool's writes and a row in `pawl_effects`, keyed by the step's idempotency
key, commit in one transaction in the tool's own database. That database need not
be the one Pawl uses.

- Crash before the commit: neither exists. The retry does the work.
- Crash after the commit: both exist. The retry returns the stored result.
- Two live workers at once: the second blocks on the primary key until the first
  commits or rolls back.

The last case is why this holds even against a worker that was frozen, replaced,
and then woke up. It does not depend on leases or clocks.

## At most once

Some effects cannot be deduplicated: an email, a call to an API without
idempotency keys. If the worker is lost, Pawl does not run the step again. If the
tool has a `reconcile` probe, the probe decides. Otherwise the step becomes a
question on the dashboard, *"send_email was interrupted and may or may not have
taken effect. What happened?"*, and the run waits. If the lost worker turns out to
be alive and reports a result, that settles it and the question is withdrawn.

An ordinary exception from such a tool is also not retried, because it may have
been raised after the effect. Raise `NotExecuted` to state that it is safe.

**Caveat.** A probe answers "has it happened?", which is not the same as "will it
still happen?". A worker frozen at exactly the wrong moment, after its last check
and before its request leaves, could act after the probe has said no. Workers confirm
the lease with the control plane before they start such a step, check it again on
their own clock right before the call, and drop the step when it runs out. That
shrinks the window to a pause in the middle of a single call. It cannot be closed
without help from the remote side. If you can choose, choose `idempotent`.

## How it is tested

[chaos/](../chaos) starts real processes and kills them. The judge is a payment
provider and mail gateway running inside the test process, out of reach of the
faults, which writes down everything that was done to it.

- **Crash points** (`test_crash_points.py`). 38 cases. Control plane and worker
  are killed just before and just after each commit, and between performing an
  effect and reporting it. Each case must reach the exact expected result.
- **Storm** (`test_storm.py`). Two control planes and three workers under load,
  with random kills and severed database connections. The seed is printed; set
  `CHAOS_SEED` to repeat the schedule.
- **Postgres crash.** An immediate shutdown with no checkpoint, then recovery from
  the write-ahead log.
- **Frozen worker.** A worker is suspended past its lease, replaced, then resumed.
- **Lossy network** (`test_network.py`). A proxy delivers requests and then drops
  the responses, so the worker cannot know whether it was heard.
- **Control group.** A tool with a side effect falsely declared as `none` must be
  caught running twice. If the suite could not see that, its other results would
  mean nothing.

After every scenario the raw event log is checked in SQL for gaps, double
outcomes, clock reversals and leftover work, and each finished history is
replayed against the code and must give the same ending.
