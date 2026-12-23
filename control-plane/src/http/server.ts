import { createHash, timingSafeEqual } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import Fastify, { type FastifyInstance } from 'fastify';
import { ZodError } from 'zod';
import type { Config } from '../config.ts';
import type { Db } from '../db.ts';
import { EngineError } from '../engine/types.ts';
import type { Notifier } from '../notifier.ts';
import { publicApi } from './public-api.ts';
import { workerApi } from './worker-api.ts';

const DASHBOARD = new Map([
  ['/', ['index.html', 'text/html; charset=utf-8']],
  ['/app.js', ['app.js', 'text/javascript; charset=utf-8']],
  ['/style.css', ['style.css', 'text/css; charset=utf-8']],
] as const);

const sha = (s: string) => createHash('sha256').update(s).digest();
const LOCAL_HOST = /^(localhost|127\.0\.0\.1|\[::1\])(:\d+)?$/;

export function buildServer(db: Db, notifier: Notifier, config: Config): FastifyInstance {
  const app = Fastify({ bodyLimit: 16 * 1024 * 1024, forceCloseConnections: true });

  app.addHook('onRequest', async (req, reply) => {
    reply.header('x-content-type-options', 'nosniff');
    reply.header('content-security-policy', "default-src 'self'; frame-ancestors 'none'; base-uri 'none'");
    if (!config.apiToken) {
      // Loopback only. Checking Host stops a web page from reaching us by
      // rebinding its own domain to 127.0.0.1.
      if (!LOCAL_HOST.test(req.headers.host ?? '')) throw new EngineError(403, 'forbidden_host', 'unexpected Host header');
      return;
    }
    if (req.url === '/healthz' || DASHBOARD.has(req.url.split('?')[0] as '/')) return;
    const given = req.headers.authorization?.replace(/^Bearer /, '') ?? '';
    if (!timingSafeEqual(sha(given), sha(config.apiToken))) throw new EngineError(401, 'unauthorized', 'missing or wrong API token');
  });

  app.setErrorHandler((err: Error & { statusCode?: number; code?: string }, _req, reply) => {
    if (err instanceof EngineError) return reply.code(err.status).send({ error: err.code, message: err.message });
    if (err instanceof ZodError) {
      const message = err.issues.slice(0, 5).map((i) => `${i.path.join('.')}: ${i.message}`).join('; ');
      return reply.code(400).send({ error: 'invalid_request', message });
    }
    if (err.statusCode && err.statusCode < 500) return reply.code(err.statusCode).send({ error: err.code, message: err.message });
    // Anything else is the database or a bug. Either way the transaction rolled
    // back, so callers may retry with the same token.
    console.error('[http]', err.message);
    return reply.code(503).send({ error: 'unavailable', message: 'temporary failure, retry' });
  });

  app.get('/healthz', async () => {
    await db.query('SELECT 1');
    return { ok: true };
  });
  for (const [route, [file, type]] of DASHBOARD) {
    app.get(route, async (_req, reply) =>
      reply.type(type).header('cache-control', 'no-cache').send(await readFile(new URL(`../../../dashboard/${file}`, import.meta.url))));
  }
  workerApi(app, db, notifier, config);
  publicApi(app, db, notifier);
  return app;
}
