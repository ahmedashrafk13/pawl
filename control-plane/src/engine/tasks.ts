import { type Db, inTx } from '../db.ts';
import { announce } from '../notifier.ts';
import { insertRun, type LockedRun, withRun } from './log.ts';
import { type Command, COMMAND_EVENTS, EngineError, type EventRow, type StepCommand, type StepErrorInfo } from './types.ts';

export type TaskLease = {
  token: string; run_id: string; workflow: string;
  /** Events after `from_seq`. 0 means the full history. */
  from_seq: number; events: EventRow[];
};

/**
 * Hands a run that has unseen events to a worker, with its history. A worker
 * that still holds the run in memory names the seq it has applied and only
 * receives what came after.
 */
export async function claimTask(
  db: Db,
  req: { token: string; worker: string; queue: string; workflows: string[]; cached: Record<string, number> },
  leaseMs: number,
): Promise<TaskLease | null> {
  type Claimed = { id: string; workflow: string; task_seen_seq: number };
  const held = () => db.query<Claimed>(
    `SELECT id, workflow, task_seen_seq FROM runs WHERE task_token = $1 AND task_state = 'leased'`, [req.token],
  ).then((r) => r.rows[0]);

  let run = await held();
  if (!run) {
    try {
      run = await inTx(db, async (tx) => (await tx.query<Claimed>(
        `WITH next AS (
           SELECT id FROM runs
           WHERE task_state = 'ready' AND queue = $1 AND task_ready_at <= now() AND workflow = ANY($2)
           ORDER BY task_ready_at LIMIT 1 FOR UPDATE SKIP LOCKED)
         UPDATE runs SET task_state = 'leased', task_token = $3, task_worker = $4,
           task_expires_at = now() + $5 * interval '1 ms', task_seen_seq = last_seq
         FROM next WHERE runs.id = next.id RETURNING runs.id, workflow, task_seen_seq`,
        [req.queue, req.workflows, req.token, req.worker, leaseMs],
      )).rows[0], 'task.claim');
    } catch (err) {
      if ((err as { code?: string }).code !== '23505') throw err;
      run = await held();
    }
  }
  if (!run) return null;
  const cached = req.cached[run.id] ?? 0;
  const from = cached <= run.task_seen_seq ? cached : 0;
  const { rows } = await db.query<EventRow>(
    'SELECT * FROM events WHERE run_id = $1 AND seq > $2 AND seq <= $3 ORDER BY seq', [run.id, from, run.task_seen_seq],
  );
  return { token: req.token, run_id: run.id, workflow: run.workflow, from_seq: from, events: rows };
}

async function holderRun(db: Db, token: string): Promise<string> {
  const { rows } = await db.query<{ id: string }>('SELECT id FROM runs WHERE task_token = $1', [token]);
  if (!rows[0]) throw new EngineError(409, 'stale_lease', 'this run was handed to another worker');
  return rows[0].id;
}

export type CompleteOutcome = 'applied' | 'duplicate' | 'superseded';

/** Turns the commands a workflow emitted into history, atomically. */
export async function completeTask(db: Db, token: string, commands: Command[]): Promise<CompleteOutcome> {
  const id = await holderRun(db, token);
  return withRun(db, id, 'task.complete', async (run): Promise<CompleteOutcome> => {
    const r = run.row;
    if (r.task_token !== token) throw new EngineError(409, 'stale_lease', 'this run was handed to another worker');
    if (r.task_state !== 'leased') return 'duplicate';
    const seen = r.task_seen_seq;
    const unseen = r.last_seq > seen;

    const closing = commands.findIndex((c) => ['complete', 'fail', 'cancelled', 'continue'].includes(c.type));
    if (closing !== -1 && closing !== commands.length - 1) {
      throw new EngineError(400, 'bad_commands', 'nothing may follow a closing command');
    }
    if (closing !== -1 && unseen) {
      // A signal landed while the workflow was deciding to finish. Accepting
      // the close would drop it silently; let the workflow look first.
      const { rowCount } = await run.tx.query(
        `SELECT 1 FROM events WHERE run_id = $1 AND seq > $2 AND type = 'SignalReceived' LIMIT 1`, [id, seen],
      );
      if (rowCount) {
        r.task_state = 'ready';
        return 'superseded';
      }
    }

    const { rows } = await run.tx.query<{ last: number }>(
      `SELECT coalesce(max(cmd_id), 0) AS last FROM events WHERE run_id = $1 AND type = ANY($2)`, [id, COMMAND_EVENTS],
    );
    let expected = rows[0]!.last;
    r.task_state = unseen ? 'ready' : 'idle';
    r.task_failures = 0;
    r.task_error = null;
    for (const c of commands) {
      if ('cmd_id' in c && c.cmd_id !== ++expected) {
        throw new EngineError(400, 'bad_commands', `expected command ${expected}, got ${c.cmd_id}`);
      }
      await apply(run, c);
    }
    return 'applied';
  });
}

async function apply(run: LockedRun, c: Command): Promise<void> {
  switch (c.type) {
    case 'step':
      return scheduleStep(run, c);
    case 'timer':
      await run.append('TimerStarted', { cmd_id: c.cmd_id, data: { fire_at: c.fire_at } });
      await insertTimer(run, c.cmd_id, c.fire_at);
      return;
    case 'interrupt':
      await run.append('InterruptRaised', { cmd_id: c.cmd_id, payload: c.payload });
      await insertInterrupt(run, c.cmd_id, c.payload);
      return;
    case 'child': {
      const queue = c.queue ?? run.row.queue;
      const child = await insertRun(run.tx, {
        workflow: c.workflow, queue, input: c.input, parentRunId: run.id, parentCmdId: c.cmd_id,
      });
      await run.append('ChildStarted', { cmd_id: c.cmd_id, data: { workflow: c.workflow, queue, run_id: child }, payload: c.input });
      return;
    }
    case 'checkpoint':
      return run.append('CheckpointRecorded', { cmd_id: c.cmd_id, data: { label: c.label }, payload: c.payload });
    case 'patch':
      return run.append('PatchRecorded', { cmd_id: c.cmd_id, data: { patch_id: c.patch_id } });
    case 'cancel':
      return cancelCommand(run, c.cmd_id, c.target);
    case 'complete':
      return run.close('completed', { result: c.payload });
    case 'fail':
      return run.close('failed', { error: c.error });
    case 'cancelled':
      return run.close('cancelled');
    case 'continue': {
      const next = await insertRun(run.tx, {
        workflow: run.row.workflow, queue: run.row.queue, input: c.input, continuedFrom: run.id,
        parentRunId: run.row.parent_run_id, parentCmdId: run.row.parent_cmd_id, signals: c.signals,
      });
      run.row.continued_to = next;
      return run.close('continued', { data: { run_id: next } });
    }
  }
}

export async function scheduleStep(run: LockedRun, c: StepCommand): Promise<void> {
  const { type: _type, cmd_id, input, ...spec } = c;
  await run.append('StepScheduled', { cmd_id, data: { ...spec, queue: spec.queue ?? run.row.queue }, payload: input });
  await insertStep(run, c);
}

export async function insertStep(run: LockedRun, c: StepCommand): Promise<void> {
  const queue = c.queue ?? run.row.queue;
  await run.tx.query(
    `INSERT INTO steps (run_id, cmd_id, name, queue, input, effect, reconcilable, max_attempts,
       backoff_ms, backoff_factor, backoff_max_ms, lease_ms, timeout_ms)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
    [run.id, c.cmd_id, c.name, queue, c.input, c.effect, c.reconcilable, c.max_attempts,
      c.backoff_ms, c.backoff_factor, c.backoff_max_ms, c.lease_ms, c.timeout_ms],
  );
  await announce(run.tx, { k: 'step', q: queue, n: c.name });
}

export async function insertTimer(run: LockedRun, cmdId: number, fireAt: number): Promise<void> {
  await run.tx.query('INSERT INTO timers (run_id, cmd_id, fire_at) VALUES ($1, $2, to_timestamp($3 / 1000.0))', [run.id, cmdId, fireAt]);
}

export async function insertInterrupt(run: LockedRun, cmdId: number, payload: string): Promise<void> {
  await run.tx.query(`INSERT INTO interrupts (run_id, cmd_id, kind, payload) VALUES ($1, $2, 'workflow', $3)`, [run.id, cmdId, payload]);
}

async function cancelCommand(run: LockedRun, cmdId: number, target: number): Promise<void> {
  await run.append('CommandCancelled', { cmd_id: cmdId, data: { target } });
  await run.tx.query(
    `WITH stopped AS (
       UPDATE steps SET status = 'cancelled'
       WHERE run_id = $1 AND cmd_id = $2 AND status IN ('ready','leased','unknown') RETURNING cmd_id)
     UPDATE step_attempts a SET ended_at = clock_timestamp(), outcome = 'cancelled'
     FROM stopped WHERE a.run_id = $1 AND a.cmd_id = stopped.cmd_id AND a.ended_at IS NULL`, [run.id, target],
  );
  await run.tx.query('DELETE FROM timers WHERE run_id = $1 AND cmd_id = $2', [run.id, target]);
  await run.tx.query(
    `UPDATE interrupts SET status = 'cancelled' WHERE run_id = $1 AND cmd_id = $2 AND status = 'pending'`, [run.id, target],
  );
  await run.tx.query(
    `INSERT INTO outbox (run_id, kind) SELECT id, 'cancel' FROM runs
     WHERE parent_run_id = $1 AND parent_cmd_id = $2 AND status = 'running'`, [run.id, target],
  );
}

/**
 * The worker could not make progress on this run: replay diverged, or the
 * workflow blocked. That is a bug in the deployed code, not in the run, so the
 * run stays open and is retried with backoff until a fixed worker picks it up.
 */
export async function failTask(db: Db, token: string, error: StepErrorInfo): Promise<void> {
  const id = await holderRun(db, token);
  await withRun(db, id, 'task.fail', async (run) => {
    const r = run.row;
    if (r.task_token !== token || r.task_state !== 'leased') return;
    r.task_state = 'ready';
    r.task_failures += 1;
    r.task_error = error;
    r.task_ready_at = new Date(Date.now() + Math.min(30_000, 250 * 2 ** Math.min(r.task_failures, 10)));
  });
}
