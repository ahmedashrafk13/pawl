import { type Db, inTx } from '../db.ts';
import type { Notifier } from '../notifier.ts';
import { lockRun, withRun } from './log.ts';
import { requestCancel } from './runs.ts';
import { expireStep } from './steps.ts';

const BATCH = 200;
const PARALLEL = 4;

async function each<T>(items: T[], fn: (item: T) => Promise<unknown>): Promise<void> {
  const queue = [...items];
  await Promise.all(Array.from({ length: Math.min(PARALLEL, queue.length) }, async () => {
    for (let item = queue.shift(); item !== undefined; item = queue.shift()) {
      try {
        await fn(item);
      } catch (err) {
        // One bad row must not stop the others; it is retried next tick.
        console.error('[scheduler]', (err as Error).message);
      }
    }
  }));
}

/**
 * Time-driven work: timers, dead workers, run-to-run messages.
 *
 * Every control plane runs this loop. There is no leader: candidates are read
 * without locks and re-checked under the run lock, so two schedulers picking
 * the same row is harmless.
 */
export class Scheduler {
  #db: Db;
  #notifier: Notifier;
  #tickMs: number;
  #stopped = false;
  #loop: Promise<void> | undefined;

  constructor(db: Db, notifier: Notifier, tickMs: number) {
    this.#db = db;
    this.#notifier = notifier;
    this.#tickMs = tickMs;
  }

  start(): void {
    this.#loop = (async () => {
      let healthy = true;
      while (!this.#stopped) {
        try {
          await this.tick();
          healthy = true;
        } catch (err) {
          if (healthy) console.error('[scheduler] tick failed:', (err as Error).message);
          healthy = false;
        }
        await new Promise((r) => setTimeout(r, this.#tickMs));
      }
    })();
  }

  async stop(): Promise<void> {
    this.#stopped = true;
    await this.#loop;
  }

  async tick(): Promise<void> {
    await this.fireTimers();
    await this.expireLeases();
    await this.deliverOutbox();
    await this.announceReady();
  }

  async fireTimers(): Promise<void> {
    const { rows } = await this.#db.query<{ run_id: string; cmd_id: number }>(
      'SELECT run_id, cmd_id FROM timers WHERE fire_at <= now() ORDER BY fire_at LIMIT $1', [BATCH],
    );
    await each(rows, (t) => withRun(this.#db, t.run_id, 'timer.fire', async (run) => {
      const { rowCount } = await run.tx.query('DELETE FROM timers WHERE run_id = $1 AND cmd_id = $2', [t.run_id, t.cmd_id]);
      if (!rowCount) return;
      await run.append('TimerFired', { cmd_id: t.cmd_id });
      run.wake();
    }));
  }

  async expireLeases(): Promise<void> {
    await this.#db.query(
      `UPDATE runs SET task_state = 'ready', task_token = NULL, task_failures = task_failures + 1, task_ready_at = now()
       WHERE id IN (SELECT id FROM runs WHERE task_state = 'leased' AND task_expires_at <= now() LIMIT $1 FOR UPDATE SKIP LOCKED)`,
      [BATCH],
    );
    const { rows } = await this.#db.query<{ run_id: string; cmd_id: number }>(
      `SELECT run_id, cmd_id FROM steps WHERE status = 'leased' AND lease_expires_at <= now() ORDER BY lease_expires_at LIMIT $1`,
      [BATCH],
    );
    await each(rows, (s) => expireStep(this.#db, s.run_id, s.cmd_id));
  }

  async deliverOutbox(): Promise<void> {
    const { rows } = await this.#db.query<{ id: string }>('SELECT id FROM outbox ORDER BY id LIMIT $1', [BATCH]);
    await each(rows, ({ id }) => inTx(this.#db, async (tx) => {
      // Deleting the message and applying it commit together: delivered once.
      const { rows: [msg] } = await tx.query(
        'DELETE FROM outbox WHERE id = (SELECT id FROM outbox WHERE id = $1 FOR UPDATE SKIP LOCKED) RETURNING *', [id],
      );
      if (!msg) return;
      const run = await lockRun(tx, msg.run_id);
      if (run.row.status !== 'running') return;
      if (msg.kind === 'cancel') {
        await requestCancel(run, 'parent closed or cancelled this run');
      } else {
        const ok = msg.data.status === 'completed';
        await run.append(ok ? 'ChildCompleted' : 'ChildFailed', { cmd_id: msg.cmd_id, data: msg.data, payload: msg.payload });
        run.wake();
      }
      await run.flush();
    }, 'outbox.deliver'));
  }

  /** Wakes pollers for work whose moment has come (retries after backoff) and
   *  covers for any NOTIFY that was lost. */
  async announceReady(): Promise<void> {
    const { rows } = await this.#db.query<{ k: 'task' | 'step'; q: string; n: string }>(
      `(SELECT 'step' AS k, queue AS q, name AS n FROM steps WHERE status = 'ready' AND ready_at <= now() LIMIT 100)
       UNION ALL
       (SELECT 'task', queue, workflow FROM runs WHERE task_state = 'ready' AND task_ready_at <= now() LIMIT 100)`,
    );
    for (const row of rows) this.#notifier.dispatch(row);
  }
}
