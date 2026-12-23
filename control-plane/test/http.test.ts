import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import type { FastifyInstance } from 'fastify';
import { loadConfig } from '../src/config.ts';
import { buildServer } from '../src/http/server.ts';
import { Notifier } from '../src/notifier.ts';
import { token, type World, world } from './helpers.ts';

let w: World, notifier: Notifier, app: FastifyInstance, secured: FastifyInstance, base: string;
const SECRET = 'a-long-enough-token';

before(async () => {
  w = await world();
  notifier = new Notifier(w.url);
  await notifier.start();
  app = buildServer(w.db, notifier, loadConfig({ DATABASE_URL: w.url }));
  secured = buildServer(w.db, notifier, loadConfig({ DATABASE_URL: w.url, PAWL_API_TOKEN: SECRET }));
  base = await app.listen({ host: '127.0.0.1', port: 0 });
});
after(async () => {
  await notifier.stop();
  await app.close();
  await secured.close();
  await w.close();
});

const post = async (path: string, body: unknown) => {
  const res = await fetch(base + path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
  return { status: res.status, body: await res.json() as any };
};

test('a long poll is answered as soon as work appears', async () => {
  const started = Date.now();
  const poll = post('/worker/poll/task', { token: token(), worker: 'w', queue: 'default', workflows: ['lp'], wait_ms: 15_000 });
  await new Promise((r) => setTimeout(r, 300));
  const run = await post('/api/runs', { workflow: 'lp', input: { a: 1 } });
  assert.equal(run.status, 201);
  const { body } = await poll;
  assert.equal(body.task.run_id, run.body.id);
  assert.ok(Date.now() - started < 10_000);
});

test('a poller that hung up is not given work', async () => {
  const ctl = new AbortController();
  const gone = fetch(`${base}/worker/poll/task`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, signal: ctl.signal,
    body: JSON.stringify({ token: token(), worker: 'gone', queue: 'default', workflows: ['hang'], wait_ms: 20_000 }),
  }).catch(() => 'aborted');
  await new Promise((r) => setTimeout(r, 300));
  ctl.abort();
  assert.equal(await gone, 'aborted');
  await new Promise((r) => setTimeout(r, 300));
  await post('/api/runs', { workflow: 'hang' });
  const next = await post('/worker/poll/task', { token: token(), worker: 'here', queue: 'default', workflows: ['hang'], wait_ms: 5_000 });
  assert.ok(next.body.task);
});

test('bad requests are explained, not crashed on', async () => {
  assert.equal((await post('/api/runs', { workflow: '' })).status, 400);
  assert.equal((await post('/api/runs', { workflow: 'x', input_json: '{oops' })).body.error, 'bad_json');
  assert.equal((await post('/api/runs/nope/cancel', {})).status, 404);
  assert.equal((await post(`/worker/steps/${token()}/complete`, { result: '1' })).body.error, 'unknown_token');
  const big = await post('/api/runs', { workflow: 'x', input: 'x'.repeat(2_000_000) });
  assert.equal(big.status, 400);
});

test('without a token only loopback Host headers are served', async () => {
  const rebound = await app.inject({ url: '/api/runs', headers: { host: 'evil.example:7070' } });
  assert.equal(rebound.statusCode, 403);
  assert.throws(() => loadConfig({ PAWL_HOST: '0.0.0.0' }), /PAWL_API_TOKEN/);
});

test('with a token every API route needs it', async () => {
  for (const url of ['/api/runs', '/api/stats', '/metrics', '/api/interrupts']) {
    assert.equal((await secured.inject({ url })).statusCode, 401, url);
    assert.equal((await secured.inject({ url, headers: { authorization: 'Bearer wrong' } })).statusCode, 401);
    assert.equal((await secured.inject({ url, headers: { authorization: `Bearer ${SECRET}` } })).statusCode, 200);
  }
  assert.equal((await secured.inject({ method: 'POST', url: '/worker/poll/step', payload: {} })).statusCode, 401);
});
