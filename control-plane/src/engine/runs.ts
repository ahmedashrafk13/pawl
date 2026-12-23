import { type Db, inTx } from '../db.ts';
import { insertRun, type LockedRun, lockRun, newRunId, withRun } from './log.ts';
import { resolveUnknown } from './steps.ts';
import { insertInterrupt, insertStep, insertTimer } from './tasks.ts';
import { CLOSE_EVENTS, EngineError, type EventRow, type StepCommand } from './types.ts';

export async function startRun(
  db: Db, r: { workflow: string; queue: string; input: string; idempotencyKey?: string | undefined },
): Promise<{ id: string; created: boolean }> {
  const existing = async () => (await db.query<{ id: string }>(
    'SELECT id FROM runs WHERE workflow = $1 AND idempotency_key = $2', [r.workflow, r.idempotencyKey],
  )).rows[0]?.id;
  if (r.idempotencyKey) {
    const id = await existing();
    if (id) return { id, created: false };
  }
  try {
    return { id: await inTx(db, (tx) => insertRun(tx, r), 'run.start'), created: true };
  } catch (err) {
    if ((err as { code?: string }).code !== '23505') throw err;
    const id = await existing();
    if (!id) throw err;
    return { id, created: false };
  }
}

/** Follows continue-as-new links to the run that is live now. */
export async function currentRunId(db: Db, id: string): Promise<string> {
  const { rows } = await db.query<{ id: string }>(
    `WITH RECURSIVE chain AS (
       SELECT id, continued_to, 0 AS depth FROM runs WHERE id = $1
       UNION ALL SELECT r.id, r.continued_to, c.depth + 1 FROM chain c JOIN runs r ON r.id = c.continued_to)
     SELECT id FROM chain ORDER BY depth DESC LIMIT 1`, [id],
  );
  if (!rows[0]) throw new EngineError(404, 'run_not_found', `no run ${id}`);
  return rows[0].id;
}

function assertOpen(run: LockedRun): void {
  if (run.row.status !== 'running') throw new EngineError(409, 'run_closed', `run is ${run.row.status}`);
}

/** Runs `fn` on the live end of a continue-as-new chain, even if the chain
 *  grows between looking it up and locking it. */
async function withCurrentRun<T>(db: Db, id: string, label: string, fn: (run: LockedRun) => Promise<T>): Promise<T> {
  for (;;) {
    const current = await currentRunId(db, id);
    const out = await withRun(db, current, label, async (run) =>
      run.row.status === 'continued' ? { moved: true as const } : { moved: false as const, value: await fn(run) });
    if (!out.moved) return out.value;
  }
}

export function signalRun(
  db: Db, id: string, s: { name: string; payload: string; dedupeKey?: string | undefined },
): Promise<{ duplicate: boolean }> {
  return withCurrentRun(db, id, 'run.signal', async (run) => {
    if (s.dedupeKey) {
      const { rowCount } = await run.tx.query(
        `SELECT 1 FROM events WHERE run_id = $1 AND type = 'SignalReceived' AND data->>'dedupe_key' = $2`, [run.id, s.dedupeKey],
      );
      if (rowCount) return { duplicate: true };
    }
    assertOpen(run);
    await run.append('SignalReceived', {
      data: { name: s.name, ...(s.dedupeKey ? { dedupe_key: s.dedupeKey } : {}) }, payload: s.payload,
    });
    run.wake();
    return { duplicate: false };
  });
}

/** Asks the workflow to stop. It sees CancelledError and may clean up first. */
export async function requestCancel(run: LockedRun, reason: string): Promise<void> {
  if (run.row.status !== 'running' || run.row.cancel_requested) return;
  run.row.cancel_requested = true;
  await run.append('CancelRequested', { data: { reason } });
  run.wake();
}

export function cancelRun(db: Db, id: string, reason: string): Promise<void> {
  return withCurrentRun(db, id, 'run.cancel', async (run) => {
    assertOpen(run);
    await requestCancel(run, reason);
  });
}

/** Ends the run now, without running any more of its code. */
export function terminateRun(db: Db, id: string, reason: string): Promise<void> {
  return withCurrentRun(db, id, 'run.terminate', async (run) => {
    assertOpen(run);
    await run.close('cancelled', { error: { type: 'Terminated', message: reason, retryable: false } });
  });
}

export async function resolveInterrupt(
  db: Db, id: string, cmdId: number,
  r: { kind: 'workflow' | 'unknown_outcome'; value: string; actor: string },
): Promise<void> {
  await withRun(db, id, 'interrupt.resolve', async (run) => {
    const { rowCount } = await run.tx.query(
      `UPDATE interrupts SET status = 'resolved', resolution = $4, resolved_by = $5, resolved_at = clock_timestamp()
       WHERE run_id = $1 AND cmd_id = $2 AND kind = $3 AND status = 'pending'`,
      [id, cmdId, r.kind, r.value, r.actor],
    );
    // Two reviewers can click at once; the first answer stands.
    if (!rowCount) throw new EngineError(409, 'not_pending', 'this interrupt is not waiting for an answer');
    if (r.kind === 'unknown_outcome') return resolveUnknown(run, cmdId, r.value, r.actor);
    await run.append('InterruptResolved', { cmd_id: cmdId, data: { actor: r.actor }, payload: r.value });
    run.wake();
  });
}

const OVERRIDABLE = new Set(['RunStarted', 'StepCompleted', 'InterruptResolved', 'SignalReceived', 'ChildCompleted']);
const OUTCOMES = new Set(['StepCompleted', 'StepFailed', 'TimerFired', 'InterruptResolved', 'ChildCompleted', 'ChildFailed']);

/**
 * Time travel. Copies history up to and including `atSeq` into a new run,
 * optionally replacing the payload of that last event, and lets it continue.
 *
 * Steps finished before the cut keep their recorded results and are not run
 * again. Work that was in flight at the cut is scheduled afresh, under the new
 * run's own idempotency keys.
 */
export async function forkRun(db: Db, sourceId: string, atSeq: number, override?: string): Promise<string> {
  return inTx(db, async (tx) => {
    const { rows: [source] } = await tx.query('SELECT * FROM runs WHERE id = $1', [sourceId]);
    if (!source) throw new EngineError(404, 'run_not_found', `no run ${sourceId}`);
    const { rows: events } = await tx.query<EventRow>(
      'SELECT * FROM events WHERE run_id = $1 AND seq <= $2 ORDER BY seq', [sourceId, atSeq],
    );
    const last = events.at(-1);
    if (!last || last.seq !== atSeq) throw new EngineError(400, 'bad_fork_point', `run has no event ${atSeq}`);
    if ((CLOSE_EVENTS as readonly string[]).includes(last.type)) {
      throw new EngineError(400, 'bad_fork_point', 'cannot fork after a run has closed; pick an earlier event');
    }
    if (override !== undefined) {
      if (!OVERRIDABLE.has(last.type)) throw new EngineError(400, 'bad_override', `${last.type} has no result to replace`);
      last.payload = override;
      last.data = { ...last.data, overridden: true };
    }

    const id = newRunId();
    await tx.query(
      `INSERT INTO runs (id, workflow, queue, input, forked_from, forked_at_seq) VALUES ($1, $2, $3, $4, $5, $6)`,
      [id, source.workflow, source.queue, events[0]!.payload, sourceId, atSeq],
    );
    const run = await lockRun(tx, id);
    const settled = new Set<number>();
    for (const e of events) {
      if (OUTCOMES.has(e.type)) settled.add(e.cmd_id!);
      if (e.type === 'CommandCancelled') settled.add(e.data.target as number);
      if (e.type === 'CancelRequested') run.row.cancel_requested = true;
    }
    for (const e of events) {
      if (e.type === 'ChildStarted' && !settled.has(e.cmd_id!)) {
        e.data.run_id = await insertRun(tx, {
          workflow: e.data.workflow as string, queue: e.data.queue as string, input: e.payload!,
          parentRunId: id, parentCmdId: e.cmd_id,
        });
      }
      // Original timestamps are kept: workflow time is derived from them.
      await tx.query(
        'INSERT INTO events (run_id, seq, type, cmd_id, data, payload, ts) VALUES ($1,$2,$3,$4,$5,$6,$7)',
        [id, e.seq, e.type, e.cmd_id, JSON.stringify(e.data), e.payload, e.ts],
      );
      if (e.cmd_id === null || settled.has(e.cmd_id)) continue;
      if (e.type === 'StepScheduled') {
        await insertStep(run, { ...(e.data as Omit<StepCommand, 'type' | 'cmd_id' | 'input'>), type: 'step', cmd_id: e.cmd_id, input: e.payload! });
      } else if (e.type === 'TimerStarted') {
        await insertTimer(run, e.cmd_id, e.data.fire_at as number);
      } else if (e.type === 'InterruptRaised') {
        await insertInterrupt(run, e.cmd_id, e.payload!);
      }
    }
    run.row.last_seq = atSeq;
    run.wake();
    await run.flush();
    return id;
  }, 'run.fork');
}
