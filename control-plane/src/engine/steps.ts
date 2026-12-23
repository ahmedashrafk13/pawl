import type { Db } from '../db.ts';
import { inTx } from '../db.ts';
import { announce } from '../notifier.ts';
import { type LockedRun, withRun } from './log.ts';
import { EngineError, type StepErrorInfo, type StepRow } from './types.ts';

export type StepLease = Pick<StepRow,
  'run_id' | 'cmd_id' | 'name' | 'input' | 'effect' | 'mode' | 'attempt' | 'max_attempts' | 'lease_ms' | 'timeout_ms'>
  & { token: string; idempotency_key: string; expires_in_ms: number };

const LEASE_COLUMNS = `s.run_id, s.cmd_id, s.name, s.input, s.effect, s.mode, s.attempt, s.max_attempts,
  s.lease_ms, s.timeout_ms, s.lease_token AS token, s.run_id || ':' || s.cmd_id AS idempotency_key,
  (extract(epoch FROM s.lease_expires_at - clock_timestamp()) * 1000)::int AS expires_in_ms`;

const isUniqueViolation = (err: unknown) => (err as { code?: string }).code === '23505';

/**
 * Hands one ready step to a worker.
 *
 * The worker picks the token. If the response to this call is lost, the worker
 * polls again with the same token and gets the same step back, so a dropped
 * packet never turns into a "lost" attempt.
 */
export async function claimStep(
  db: Db, req: { token: string; worker: string; queue: string; names: string[] },
): Promise<StepLease | null> {
  const held = () => db.query<StepLease>(
    `SELECT ${LEASE_COLUMNS} FROM steps s WHERE s.lease_token = $1 AND s.status = 'leased'`, [req.token],
  ).then((r) => r.rows[0] ?? null);

  const again = await held();
  if (again) return again;
  try {
    return await inTx(db, async (tx) => {
      const { rows } = await tx.query<StepLease>(
        `WITH next AS (
           SELECT run_id, cmd_id FROM steps
           WHERE status = 'ready' AND queue = $1 AND ready_at <= now() AND name = ANY($2)
           ORDER BY ready_at LIMIT 1 FOR UPDATE SKIP LOCKED),
         s AS (
           UPDATE steps SET status = 'leased', attempt = attempt + 1, lease_token = $3, worker = $4,
             lease_expires_at = now() + lease_ms * interval '1 ms',
             deadline_at = now() + timeout_ms * interval '1 ms'
           FROM next WHERE steps.run_id = next.run_id AND steps.cmd_id = next.cmd_id
           RETURNING steps.*),
         logged AS (
           INSERT INTO step_attempts (run_id, cmd_id, attempt, mode, worker, lease_token, started_at)
           SELECT run_id, cmd_id, attempt, mode, worker, lease_token, clock_timestamp() FROM s)
         SELECT ${LEASE_COLUMNS} FROM s`,
        [req.queue, req.names, req.token, req.worker],
      );
      if (rows[0]) await announce(tx, { k: 'run', id: rows[0].run_id });
      return rows[0] ?? null;
    }, 'step.claim');
  } catch (err) {
    // An older poll of ours, thought dead, claimed with this token first.
    if (isUniqueViolation(err)) return held();
    throw err;
  }
}

async function locate(db: Db, token: string): Promise<{ run_id: string; cmd_id: number }> {
  const { rows } = await db.query<{ run_id: string; cmd_id: number }>(
    'SELECT run_id, cmd_id FROM step_attempts WHERE lease_token = $1', [token],
  );
  if (!rows[0]) throw new EngineError(404, 'unknown_token', 'no attempt has this token');
  return rows[0];
}

async function getStep(run: LockedRun, cmdId: number): Promise<StepRow> {
  const { rows } = await run.tx.query<StepRow>(
    'SELECT * FROM steps WHERE run_id = $1 AND cmd_id = $2 FOR UPDATE', [run.id, cmdId],
  );
  if (!rows[0]) throw new EngineError(404, 'step_not_found', `no step ${cmdId} in ${run.id}`);
  return rows[0];
}

async function endAttempt(
  run: LockedRun, step: StepRow, outcome: 'completed' | 'failed' | 'lost' | 'timed_out', error?: StepErrorInfo,
): Promise<void> {
  await run.tx.query(
    `UPDATE step_attempts SET ended_at = clock_timestamp(), outcome = $4, error = $5
     WHERE run_id = $1 AND cmd_id = $2 AND attempt = $3`,
    [run.id, step.cmd_id, step.attempt, outcome, error ? JSON.stringify(error) : null],
  );
}

async function settle(
  run: LockedRun, step: StepRow, status: 'completed' | 'failed',
  out: { result?: string; error?: StepErrorInfo; by?: string },
): Promise<void> {
  await run.tx.query('UPDATE steps SET status = $3 WHERE run_id = $1 AND cmd_id = $2', [run.id, step.cmd_id, status]);
  await run.tx.query(
    `UPDATE interrupts SET status = 'cancelled'
     WHERE run_id = $1 AND cmd_id = $2 AND kind = 'unknown_outcome' AND status = 'pending'`,
    [run.id, step.cmd_id],
  );
  const by = out.by ? { resolved_by: out.by } : {};
  await run.append(status === 'completed' ? 'StepCompleted' : 'StepFailed', {
    cmd_id: step.cmd_id,
    data: { attempts: step.attempt, ...by, ...(out.error ? { error: out.error } : {}) },
    payload: out.result ?? null,
  });
  run.wake();
}

async function requeue(run: LockedRun, step: StepRow, mode: StepRow['mode'], delayMs: number): Promise<void> {
  // lease_token stays: until someone else claims the step, the previous holder
  // is still the only one that ever ran it, and its late result is welcome.
  await run.tx.query(
    `UPDATE steps SET status = 'ready', mode = $3, ready_at = now() + $4 * interval '1 ms'
     WHERE run_id = $1 AND cmd_id = $2`,
    [run.id, step.cmd_id, mode, delayMs],
  );
  if (delayMs === 0) await announce(run.tx, { k: 'step', q: step.queue, n: step.name });
}

function backoff(step: StepRow): number {
  const base = Math.min(step.backoff_max_ms, step.backoff_ms * step.backoff_factor ** (step.attempt - 1));
  return Math.round(base * (0.5 + Math.random() / 2));
}

/** Checks the fencing token. Anyone but the latest holder is turned away. */
function assertHolder(step: StepRow, token: string, allowed: StepRow['status'][]): void {
  if (step.lease_token !== token) throw new EngineError(409, 'stale_lease', 'this step was handed to another worker');
  if (step.status === 'cancelled') throw new EngineError(409, 'cancelled', 'this step was cancelled');
  if (!allowed.includes(step.status)) throw new EngineError(409, 'stale_lease', `step is ${step.status}`);
}

export async function completeStep(db: Db, token: string, result: string): Promise<{ duplicate: boolean }> {
  const at = await locate(db, token);
  return withRun(db, at.run_id, 'step.complete', async (run) => {
    const step = await getStep(run, at.cmd_id);
    if (step.lease_token === token && step.status === 'completed') return { duplicate: true };
    // 'ready' and 'unknown' mean the lease ran out but nobody took over. The
    // result is still the truth, so take it.
    assertHolder(step, token, ['leased', 'ready', 'unknown']);
    await endAttempt(run, step, 'completed');
    await settle(run, step, 'completed', { result });
    return { duplicate: false };
  });
}

export async function failStep(db: Db, token: string, error: StepErrorInfo): Promise<{ retrying: boolean }> {
  const at = await locate(db, token);
  return withRun(db, at.run_id, 'step.fail', async (run) => {
    const step = await getStep(run, at.cmd_id);
    if (step.lease_token === token && step.status === 'failed') return { retrying: false };
    assertHolder(step, token, ['leased', 'unknown']);
    await endAttempt(run, step, 'failed', error);
    if (step.mode === 'reconcile') {
      // The probe failed, which says nothing about the original call.
      if (error.retryable && step.attempt < step.max_attempts + 5) {
        await requeue(run, step, 'reconcile', backoff(step));
        return { retrying: true };
      }
      await askHuman(run, step, `reconcile probe failed: ${error.type}: ${error.message}`);
      return { retrying: false };
    }
    if (error.retryable && step.attempt < step.max_attempts) {
      await run.tx.query(
        `UPDATE interrupts SET status = 'cancelled'
         WHERE run_id = $1 AND cmd_id = $2 AND kind = 'unknown_outcome' AND status = 'pending'`,
        [run.id, step.cmd_id],
      );
      await requeue(run, step, 'execute', backoff(step));
      return { retrying: true };
    }
    await settle(run, step, 'failed', { error });
    return { retrying: false };
  });
}

/** A reconcile probe proved the lost attempt never took effect. */
export async function markNotExecuted(db: Db, token: string): Promise<void> {
  const at = await locate(db, token);
  await withRun(db, at.run_id, 'step.not_executed', async (run) => {
    const step = await getStep(run, at.cmd_id);
    if (step.lease_token === token && step.mode === 'execute' && step.status === 'ready') return;
    assertHolder(step, token, ['leased']);
    if (step.mode !== 'reconcile') throw new EngineError(409, 'not_reconciling', 'step is not being reconciled');
    await endAttempt(run, step, 'completed');
    await requeue(run, step, 'execute', 0);
  });
}

export async function heartbeatStep(db: Db, token: string): Promise<void> {
  const { rowCount } = await db.query(
    `UPDATE steps SET lease_expires_at = least(now() + lease_ms * interval '1 ms', deadline_at)
     WHERE lease_token = $1 AND status = 'leased'`, [token],
  );
  if (rowCount) return;
  const at = await locate(db, token);
  const { rows } = await db.query<{ status: string }>(
    'SELECT status FROM steps WHERE run_id = $1 AND cmd_id = $2', [at.run_id, at.cmd_id],
  );
  if (rows[0]?.status === 'cancelled') throw new EngineError(409, 'cancelled', 'this step was cancelled');
  throw new EngineError(409, 'stale_lease', 'lease expired');
}

async function askHuman(run: LockedRun, step: StepRow, why: string): Promise<void> {
  await run.tx.query(`UPDATE steps SET status = 'unknown' WHERE run_id = $1 AND cmd_id = $2`, [run.id, step.cmd_id]);
  await run.tx.query(
    `INSERT INTO interrupts (run_id, cmd_id, kind, attempt, payload) VALUES ($1, $2, 'unknown_outcome', $3, $4)`,
    [run.id, step.cmd_id, step.attempt, JSON.stringify({
      question: `"${step.name}" was interrupted and may or may not have taken effect. What happened?`,
      why, step: step.name, options: ['completed', 'retry', 'fail'],
    })],
  );
}

/**
 * The lease ran out. What that means depends on what the tool can do to the
 * world, which is why every tool has to declare an effect.
 */
export async function expireStep(db: Db, runId: string, cmdId: number): Promise<void> {
  await withRun(db, runId, 'step.expire', async (run) => {
    const step = await getStep(run, cmdId);
    if (step.status !== 'leased') return;
    const { rows } = await run.tx.query<{ expired: boolean; timed_out: boolean }>(
      'SELECT $1::timestamptz <= now() AS expired, $2::timestamptz <= now() AS timed_out',
      [step.lease_expires_at, step.deadline_at],
    );
    if (!rows[0]!.expired) return; // a heartbeat won the race
    const outcome = rows[0]!.timed_out ? 'timed_out' : 'lost';
    const error: StepErrorInfo = outcome === 'timed_out'
      ? { type: 'StepTimeout', message: `no result within ${step.timeout_ms} ms`, retryable: true }
      : { type: 'WorkerLost', message: `worker ${step.worker} stopped responding`, retryable: true };
    await endAttempt(run, step, outcome, error);

    if (step.effect === 'at_most_once') {
      const canProbe = step.reconcilable && (step.mode === 'execute' || step.attempt < step.max_attempts + 5);
      if (canProbe) await requeue(run, step, 'reconcile', step.mode === 'execute' ? 0 : backoff(step));
      else await askHuman(run, step, error.message);
      return;
    }
    if (step.attempt < step.max_attempts) await requeue(run, step, 'execute', step.attempt === 1 ? 0 : backoff(step));
    else await settle(run, step, 'failed', { error });
  });
}

/** Applies a human's answer to an `unknown_outcome` interrupt. */
export async function resolveUnknown(run: LockedRun, cmdId: number, value: string, actor: string): Promise<void> {
  let answer: { action?: unknown; result?: unknown };
  try {
    answer = JSON.parse(value) as typeof answer;
  } catch {
    answer = {};
  }
  const step = await getStep(run, cmdId);
  switch (answer?.action) {
    case 'completed':
      await settle(run, step, 'completed', { result: JSON.stringify(answer.result ?? null), by: actor });
      return;
    case 'retry':
      await requeue(run, step, 'execute', 0);
      return;
    case 'fail':
      await settle(run, step, 'failed', {
        by: actor, error: { type: 'UnknownOutcome', message: `marked as failed by ${actor}`, retryable: false },
      });
      return;
    default:
      throw new EngineError(400, 'bad_resolution', 'expected {"action": "completed" | "retry" | "fail", "result"?: ...}');
  }
}
