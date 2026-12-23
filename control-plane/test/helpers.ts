import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { createPool, type Db, migrate } from '../src/db.ts';
import { claimStep, type StepLease } from '../src/engine/steps.ts';
import { claimTask, completeTask, type TaskLease } from '../src/engine/tasks.ts';
import { Command } from '../src/engine/types.ts';
import { Scheduler } from '../src/engine/scheduler.ts';
import { Notifier } from '../src/notifier.ts';

const ADMIN = process.env.DATABASE_URL ?? 'postgres://postgres@127.0.0.1:5544/pawl';

export type World = { db: Db; url: string; scheduler: Scheduler; close: () => Promise<void> };

/** A migrated, empty database that is dropped afterwards. */
export async function world(): Promise<World> {
  const name = `pawl_test_${randomUUID().slice(0, 8)}`;
  const admin = new pg.Client({ connectionString: ADMIN });
  await admin.connect();
  await admin.query(`CREATE DATABASE ${name}`);
  const url = new URL(ADMIN);
  url.pathname = `/${name}`;
  const db = createPool(url.href, 8);
  await migrate(db);
  const scheduler = new Scheduler(db, new Notifier(url.href), 50);
  return {
    db, url: url.href, scheduler,
    close: async () => {
      await db.end();
      await admin.query(`DROP DATABASE ${name} WITH (FORCE)`);
      await admin.end();
    },
  };
}

export const token = () => randomUUID();

export const step = (cmd_id: number, extra: Record<string, unknown> = {}) => Command.parse({
  type: 'step', cmd_id, name: 'work', input: '{}', effect: 'none', max_attempts: 3,
  backoff_ms: 0, backoff_factor: 1, backoff_max_ms: 0, lease_ms: 60_000, timeout_ms: 600_000, ...extra,
});

export async function takeTask(db: Db, workflow = 'wf'): Promise<TaskLease> {
  const t = await claimTask(db, { token: token(), worker: 'w', queue: 'default', workflows: [workflow], cached: {} }, 60_000);
  if (!t) throw new Error('no task ready');
  return t;
}

export async function advance(db: Db, commands: Command[], workflow = 'wf'): Promise<TaskLease> {
  const t = await takeTask(db, workflow);
  await completeTask(db, t.token, commands);
  return t;
}

export function takeStep(db: Db, worker = 'w', t = token()): Promise<StepLease | null> {
  return claimStep(db, { token: t, worker, queue: 'default', names: ['work'] });
}

export const expireAll = (db: Db) => db.query(`UPDATE steps SET lease_expires_at = now() - interval '1 s' WHERE status = 'leased'`);

export async function history(db: Db, id: string): Promise<string[]> {
  return (await db.query<{ type: string }>('SELECT type FROM events WHERE run_id = $1 ORDER BY seq', [id])).rows.map((r) => r.type);
}

export async function runRow(db: Db, id: string) {
  return (await db.query('SELECT * FROM runs WHERE id = $1', [id])).rows[0];
}
