import { z } from 'zod';

const Env = z.object({
  DATABASE_URL: z.string().default('postgres://postgres@127.0.0.1:5544/pawl'),
  PAWL_HOST: z.string().default('127.0.0.1'),
  PAWL_PORT: z.coerce.number().int().default(7070),
  PAWL_API_TOKEN: z.string().min(16).optional(),
  PAWL_TICK_MS: z.coerce.number().int().min(20).default(200),
  PAWL_TASK_LEASE_MS: z.coerce.number().int().min(200).default(15_000),
  PAWL_DB_POOL: z.coerce.number().int().min(2).default(10),
});

export type Config = {
  databaseUrl: string;
  host: string;
  port: number;
  apiToken: string | undefined;
  tickMs: number;
  taskLeaseMs: number;
  poolSize: number;
};

const LOOPBACK = new Set(['127.0.0.1', '::1', 'localhost']);

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const e = Env.parse(env);
  if (!e.PAWL_API_TOKEN && !LOOPBACK.has(e.PAWL_HOST)) {
    throw new Error('refusing to listen on a non-loopback address without PAWL_API_TOKEN');
  }
  return {
    databaseUrl: e.DATABASE_URL,
    host: e.PAWL_HOST,
    port: e.PAWL_PORT,
    apiToken: e.PAWL_API_TOKEN,
    tickMs: e.PAWL_TICK_MS,
    taskLeaseMs: e.PAWL_TASK_LEASE_MS,
    poolSize: e.PAWL_DB_POOL,
  };
}
