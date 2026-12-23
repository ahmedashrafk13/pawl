import { readdir, readFile } from 'node:fs/promises';
import pg from 'pg';
import { fault } from './faults.ts';

export type Db = pg.Pool;
export type Tx = pg.PoolClient;

export function createPool(connectionString: string, max: number): Db {
  const pool = new pg.Pool({ connectionString, max, connectionTimeoutMillis: 5_000 });
  // An idle client losing its connection must not take the process down.
  pool.on('error', (err) => console.error('[db] idle client error:', err.message));
  return pool;
}

export async function inTx<T>(db: Db, fn: (tx: Tx) => Promise<T>, label = 'tx'): Promise<T> {
  const client = await db.connect();
  let broken: Error | undefined;
  const onError = (err: Error) => { broken = err; };
  client.on('error', onError);
  try {
    await client.query('BEGIN');
    const out = await fn(client);
    fault(`${label}.before_commit`);
    await client.query('COMMIT');
    fault(`${label}.after_commit`);
    return out;
  } catch (err) {
    await client.query('ROLLBACK').catch((e: Error) => { broken = e; });
    throw err;
  } finally {
    client.off('error', onError);
    client.release(broken);
  }
}

const MIGRATION_LOCK = 7_295_551;

export async function migrate(db: Db): Promise<string[]> {
  const dir = new URL('../migrations/', import.meta.url);
  const files = (await readdir(dir)).filter((f) => f.endsWith('.sql')).sort();
  return inTx(db, async (tx) => {
    // Several control planes may boot at once; only one migrates.
    await tx.query('SELECT pg_advisory_xact_lock($1)', [MIGRATION_LOCK]);
    await tx.query(
      'CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())',
    );
    const { rows } = await tx.query<{ name: string }>('SELECT name FROM schema_migrations');
    const done = new Set(rows.map((r) => r.name));
    const applied: string[] = [];
    for (const file of files) {
      if (done.has(file)) continue;
      await tx.query(await readFile(new URL(file, dir), 'utf8'));
      await tx.query('INSERT INTO schema_migrations (name) VALUES ($1)', [file]);
      applied.push(file);
    }
    return applied;
  }, 'migrate');
}
