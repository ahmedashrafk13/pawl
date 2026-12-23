import type { FastifyInstance } from 'fastify';
import { z } from 'zod';
import type { Db } from '../db.ts';
import { cancelRun, currentRunId, forkRun, resolveInterrupt, signalRun, startRun, terminateRun } from '../engine/runs.ts';
import { EngineError, Payload } from '../engine/types.ts';
import type { Notifier } from '../notifier.ts';
import { hangup } from './worker-api.ts';

const RunParams = z.object({ id: z.string().max(100) });
const Name = z.string().min(1).max(200);
const Wait = z.coerce.number().int().min(0).max(30_000).default(0);

/** People send `input: {...}`; SDKs send `input_json: "..."`, which reaches the
 *  database byte for byte (JavaScript would round large integers). */
function payload(body: Record<string, unknown>, field: string): string | undefined {
  const raw = body[`${field}_json`];
  if (raw !== undefined) {
    const text = Payload.parse(raw);
    try {
      JSON.parse(text);
    } catch {
      throw new EngineError(400, 'bad_json', `${field}_json is not valid JSON`);
    }
    return text;
  }
  return body[field] === undefined ? undefined : Payload.parse(JSON.stringify(body[field]));
}

const Body = z.record(z.string(), z.unknown());

export function publicApi(app: FastifyInstance, db: Db, notifier: Notifier): void {
  app.post('/api/runs', async (req, reply) => {
    const body = Body.parse(req.body);
    const r = z.object({ workflow: Name, queue: Name.default('default'), idempotency_key: Name.optional() }).parse(body);
    const run = await startRun(db, {
      workflow: r.workflow, queue: r.queue, input: payload(body, 'input') ?? 'null', idempotencyKey: r.idempotency_key,
    });
    return reply.code(run.created ? 201 : 200).send(run);
  });

  app.get('/api/runs', async (req) => {
    const q = z.object({
      status: z.enum(['running', 'completed', 'failed', 'cancelled', 'continued']).optional(),
      workflow: Name.optional(), before: z.iso.datetime().optional(),
      limit: z.coerce.number().int().min(1).max(200).default(50),
    }).parse(req.query);
    const { rows } = await db.query(
      `SELECT r.id, r.workflow, r.queue, r.status, r.created_at, r.closed_at, r.last_seq, r.task_error, r.task_failures,
         r.parent_run_id, r.forked_from, r.forked_at_seq, r.continued_from, r.cancel_requested,
         (SELECT count(*)::int FROM interrupts i WHERE i.run_id = r.id AND i.status = 'pending') AS waiting,
         (SELECT count(*)::int FROM step_attempts a WHERE a.run_id = r.id AND a.outcome IN ('lost','timed_out')) AS lost_attempts,
         (SELECT count(*)::int FROM steps s WHERE s.run_id = r.id) AS steps
       FROM runs r
       WHERE ($1::text IS NULL OR r.status = $1) AND ($2::text IS NULL OR r.workflow = $2)
         AND ($3::timestamptz IS NULL OR r.created_at < $3)
       ORDER BY r.created_at DESC LIMIT $4`,
      [q.status ?? null, q.workflow ?? null, q.before ?? null, q.limit],
    );
    return { runs: rows };
  });

  app.get('/api/runs/:id', async (req) => {
    const { id } = RunParams.parse(req.params);
    const { rows: [run] } = await db.query(
      `SELECT id, workflow, queue, status, input, result, error, parent_run_id, forked_from, forked_at_seq,
         continued_from, continued_to, last_seq, task_state, task_worker, task_failures, task_error,
         cancel_requested, created_at, closed_at, clock_timestamp() AS now FROM runs WHERE id = $1`, [id],
    );
    if (!run) throw new EngineError(404, 'run_not_found', `no run ${id}`);
    const all = async (sql: string) => (await db.query(sql, [id])).rows;
    const steps = await all(
      `SELECT cmd_id, name, status, effect, mode, attempt, max_attempts, worker, ready_at FROM steps WHERE run_id = $1 ORDER BY cmd_id`);
    const attempts = await all(
      `SELECT cmd_id, attempt, mode, worker, started_at, ended_at, outcome, error FROM step_attempts
       WHERE run_id = $1 ORDER BY cmd_id, attempt`);
    const interrupts = await all(
      `SELECT cmd_id, kind, attempt, payload, status, resolution, resolved_by, created_at, resolved_at
       FROM interrupts WHERE run_id = $1 ORDER BY created_at`);
    const children = await all(
      `SELECT id, workflow, status, parent_cmd_id, created_at, closed_at FROM runs WHERE parent_run_id = $1 ORDER BY created_at`);
    const forks = await all(
      `SELECT id, status, forked_at_seq, created_at FROM runs WHERE forked_from = $1 ORDER BY created_at`);
    return { run, steps, attempts, interrupts, children, forks };
  });

  app.get('/api/runs/:id/events', async (req, reply) => {
    const { id } = RunParams.parse(req.params);
    const q = z.object({ after: z.coerce.number().int().min(0).default(0), wait_ms: Wait }).parse(req.query);
    const read = async () => (await db.query(
      'SELECT seq, type, cmd_id, data, payload, ts FROM events WHERE run_id = $1 AND seq > $2 ORDER BY seq LIMIT 2000', [id, q.after],
    )).rows;
    const signal = hangup(reply);
    const quit = new AbortController();
    const woken = notifier.waitForRun(id, q.wait_ms, AbortSignal.any([signal, quit.signal]));
    let events = await read();
    if (events.length || q.wait_ms === 0) quit.abort();
    else {
      await woken;
      events = await read();
    }
    return { events };
  });

  app.get('/api/runs/:id/result', async (req, reply) => {
    const { id } = RunParams.parse(req.params);
    const { wait_ms } = z.object({ wait_ms: Wait }).parse(req.query);
    const deadline = Date.now() + wait_ms;
    const signal = hangup(reply);
    for (;;) {
      const current = await currentRunId(db, id);
      const quit = new AbortController();
      const woken = notifier.waitForRun(current, Math.min(2_000, deadline - Date.now()), AbortSignal.any([signal, quit.signal]));
      const { rows: [run] } = await db.query('SELECT id, status, result, error FROM runs WHERE id = $1', [current]);
      const done = run.status !== 'running' && run.status !== 'continued';
      if (done || signal.aborted || Date.now() >= deadline) {
        quit.abort();
        return run;
      }
      await woken;
    }
  });

  app.post('/api/runs/:id/signal', async (req) => {
    const { id } = RunParams.parse(req.params);
    const body = Body.parse(req.body);
    const s = z.object({ name: Name, dedupe_key: Name.optional() }).parse(body);
    return signalRun(db, id, { name: s.name, payload: payload(body, 'payload') ?? 'null', dedupeKey: s.dedupe_key });
  });

  const Reason = z.object({ reason: z.string().max(500).default('requested by operator') });
  app.post('/api/runs/:id/cancel', async (req) => {
    await cancelRun(db, RunParams.parse(req.params).id, Reason.parse(req.body ?? {}).reason);
    return { ok: true };
  });
  app.post('/api/runs/:id/terminate', async (req) => {
    await terminateRun(db, RunParams.parse(req.params).id, Reason.parse(req.body ?? {}).reason);
    return { ok: true };
  });

  app.post('/api/runs/:id/fork', async (req, reply) => {
    const body = Body.parse(req.body);
    const { at_seq } = z.object({ at_seq: z.number().int().min(1) }).parse(body);
    const id = await forkRun(db, RunParams.parse(req.params).id, at_seq, payload(body, 'override'));
    return reply.code(201).send({ id });
  });

  app.get('/api/interrupts', async () => ({
    interrupts: (await db.query(
      `SELECT i.run_id, i.cmd_id, i.kind, i.attempt, i.payload, i.created_at, r.workflow
       FROM interrupts i JOIN runs r ON r.id = i.run_id WHERE i.status = 'pending' ORDER BY i.created_at LIMIT 200`)).rows,
  }));

  app.post('/api/runs/:id/interrupts/:cmd/resolve', async (req) => {
    const { id, cmd } = z.object({ id: z.string(), cmd: z.coerce.number().int().positive() }).parse(req.params);
    const body = Body.parse(req.body);
    const r = z.object({ kind: z.enum(['workflow', 'unknown_outcome']).default('workflow'), actor: Name.default('operator') }).parse(body);
    await resolveInterrupt(db, id, cmd, { ...r, value: payload(body, 'value') ?? 'null' });
    return { ok: true };
  });

  app.get('/api/workers', async () => ({
    workers: (await db.query(
      `SELECT id, queue, workflows, steps, started_at, last_seen, last_seen > now() - interval '15 seconds' AS alive
       FROM workers WHERE last_seen > now() - interval '1 hour' ORDER BY last_seen DESC LIMIT 100`)).rows,
  }));

  const stats = async () => (await db.query(
    `SELECT
       (SELECT coalesce(json_object_agg(status, n), '{}') FROM (SELECT status, count(*)::int n FROM runs GROUP BY 1) t) AS runs,
       (SELECT coalesce(json_object_agg(outcome, n), '{}') FROM
          (SELECT coalesce(outcome, 'in_flight') outcome, count(*)::int n FROM step_attempts GROUP BY 1) t) AS attempts,
       (SELECT count(*)::int FROM interrupts WHERE status = 'pending') AS waiting_on_human,
       (SELECT count(*)::int FROM steps WHERE status = 'ready') AS steps_ready,
       (SELECT count(*)::int FROM runs WHERE task_state = 'ready') AS tasks_ready,
       (SELECT count(*)::int FROM workers WHERE last_seen > now() - interval '15 seconds') AS workers`)).rows[0];

  app.get('/api/stats', stats);

  app.get('/metrics', async (_req, reply) => {
    const s = await stats();
    const lines = [
      '# TYPE pawl_runs gauge',
      ...Object.entries(s.runs).map(([k, v]) => `pawl_runs{status="${k}"} ${v}`),
      '# TYPE pawl_step_attempts gauge',
      ...Object.entries(s.attempts).map(([k, v]) => `pawl_step_attempts{outcome="${k}"} ${v}`),
      '# TYPE pawl_interrupts_pending gauge', `pawl_interrupts_pending ${s.waiting_on_human}`,
      '# TYPE pawl_queue_depth gauge',
      `pawl_queue_depth{kind="step"} ${s.steps_ready}`, `pawl_queue_depth{kind="task"} ${s.tasks_ready}`,
      '# TYPE pawl_workers_alive gauge', `pawl_workers_alive ${s.workers}`,
    ];
    return reply.type('text/plain; version=0.0.4').send(`${lines.join('\n')}\n`);
  });
}
