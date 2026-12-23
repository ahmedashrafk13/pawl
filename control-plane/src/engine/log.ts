import { randomBytes } from 'node:crypto';
import { type Db, inTx, type Tx } from '../db.ts';
import { announce } from '../notifier.ts';
import { EngineError, type EventType, type RunRow, type RunStatus, type StepErrorInfo } from './types.ts';

export function newRunId(): string {
  // Time-ordered prefix keeps the primary-key index append-mostly.
  return `run_${Date.now().toString(36).padStart(9, '0')}${randomBytes(6).toString('hex')}`;
}

/**
 * A run with its row lock held.
 *
 * All history writes go through here. Holding the row lock serialises appends,
 * so `seq` has no gaps and event timestamps never go backwards.
 */
export class LockedRun {
  readonly tx: Tx;
  readonly row: RunRow;

  constructor(tx: Tx, row: RunRow) {
    this.tx = tx;
    this.row = row;
  }

  get id(): string {
    return this.row.id;
  }

  async append(
    type: EventType,
    e: { cmd_id?: number | null; data?: Record<string, unknown>; payload?: string | null } = {},
  ): Promise<void> {
    this.row.last_seq += 1;
    await this.tx.query(
      `INSERT INTO events (run_id, seq, type, cmd_id, data, payload, ts)
       VALUES ($1, $2, $3, $4, $5, $6,
               greatest(clock_timestamp(), (SELECT ts FROM events WHERE run_id = $1 AND seq = $2 - 1)))`,
      [this.id, this.row.last_seq, type, e.cmd_id ?? null, JSON.stringify(e.data ?? {}), e.payload ?? null],
    );
  }

  /** Something happened that workflow code must react to. */
  wake(): void {
    if (this.row.status !== 'running') return;
    // 'leased': the holder's completion will see last_seq moved and re-queue.
    // 'ready': already queued, possibly backing off after a bad deploy.
    if (this.row.task_state === 'idle') {
      this.row.task_state = 'ready';
      this.row.task_ready_at = new Date(0);
    }
  }

  /** Ends the run and releases everything it still had in flight. */
  async close(
    status: Exclude<RunStatus, 'running'>,
    e: { result?: string; error?: StepErrorInfo; data?: Record<string, unknown> } = {},
  ): Promise<void> {
    const type = ({ completed: 'RunCompleted', failed: 'RunFailed', cancelled: 'RunCancelled', continued: 'RunContinued' } as const)[status];
    await this.append(type, {
      data: { ...e.data, ...(e.error ? { error: e.error } : {}) },
      payload: e.result ?? null,
    });
    this.row.status = status;
    this.row.result = e.result ?? null;
    this.row.error = e.error ?? null;
    this.row.task_state = 'idle';

    await this.tx.query(
      `WITH stopped AS (
         UPDATE steps SET status = 'cancelled'
         WHERE run_id = $1 AND status IN ('ready','leased','unknown') RETURNING cmd_id)
       UPDATE step_attempts a SET ended_at = clock_timestamp(), outcome = 'cancelled'
       FROM stopped WHERE a.run_id = $1 AND a.cmd_id = stopped.cmd_id AND a.ended_at IS NULL`,
      [this.id],
    );
    await this.tx.query('DELETE FROM timers WHERE run_id = $1', [this.id]);
    await this.tx.query(`UPDATE interrupts SET status = 'cancelled' WHERE run_id = $1 AND status = 'pending'`, [this.id]);
    await this.tx.query(
      `INSERT INTO outbox (run_id, kind) SELECT id, 'cancel' FROM runs WHERE parent_run_id = $1 AND status = 'running'`,
      [this.id],
    );
    if (this.row.parent_run_id && status !== 'continued') {
      await this.tx.query(
        `INSERT INTO outbox (run_id, kind, cmd_id, data, payload) VALUES ($1, 'child_closed', $2, $3, $4)`,
        [this.row.parent_run_id, this.row.parent_cmd_id,
          JSON.stringify({ child_run_id: this.id, status, error: e.error ?? null }), e.result ?? null],
      );
    }
  }

  async flush(): Promise<void> {
    const r = this.row;
    await this.tx.query(
      `UPDATE runs SET status = $2, result = $3, error = $4, last_seq = $5,
         task_state = $6, task_ready_at = greatest($7, created_at), task_token = $8, task_worker = $9,
         task_expires_at = $10, task_seen_seq = $11, task_failures = $12, task_error = $13,
         cancel_requested = $14, continued_to = $15,
         closed_at = CASE WHEN $2 = 'running' THEN NULL ELSE coalesce(closed_at, clock_timestamp()) END
       WHERE id = $1`,
      [r.id, r.status, r.result, r.error && JSON.stringify(r.error), r.last_seq,
        r.task_state, r.task_ready_at, r.task_token, r.task_worker, r.task_expires_at, r.task_seen_seq,
        r.task_failures, r.task_error && JSON.stringify(r.task_error), r.cancel_requested, r.continued_to],
    );
    if (r.task_state === 'ready') await announce(this.tx, { k: 'task', q: r.queue, n: r.workflow });
    await announce(this.tx, { k: 'run', id: r.id });
  }
}

export async function lockRun(tx: Tx, id: string): Promise<LockedRun> {
  const { rows } = await tx.query<RunRow>('SELECT * FROM runs WHERE id = $1 FOR UPDATE', [id]);
  if (!rows[0]) throw new EngineError(404, 'run_not_found', `no run ${id}`);
  return new LockedRun(tx, rows[0]);
}

/** The one way to change a run: lock it, mutate it, flush it, commit. */
export function withRun<T>(db: Db, id: string, label: string, fn: (run: LockedRun) => Promise<T>): Promise<T> {
  return inTx(db, async (tx) => {
    const run = await lockRun(tx, id);
    const out = await fn(run);
    await run.flush();
    return out;
  }, label);
}

/** Inserts a run and its first event. The caller must not hold another run it
 *  could deadlock with; a brand-new row has no other lockers. */
export async function insertRun(
  tx: Tx,
  r: {
    workflow: string; queue: string; input: string; idempotencyKey?: string | null | undefined;
    parentRunId?: string | null; parentCmdId?: number | null; continuedFrom?: string;
    signals?: { name: string; payload: string }[];
  },
): Promise<string> {
  const id = newRunId();
  await tx.query(
    `INSERT INTO runs (id, workflow, queue, input, idempotency_key, parent_run_id, parent_cmd_id, continued_from)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
    [id, r.workflow, r.queue, r.input, r.idempotencyKey ?? null, r.parentRunId ?? null, r.parentCmdId ?? null, r.continuedFrom ?? null],
  );
  const run = await lockRun(tx, id);
  await run.append('RunStarted', { data: { workflow: r.workflow, seed: randomBytes(16).toString('hex') }, payload: r.input });
  for (const s of r.signals ?? []) await run.append('SignalReceived', { data: { name: s.name }, payload: s.payload });
  run.wake();
  await run.flush();
  return id;
}
