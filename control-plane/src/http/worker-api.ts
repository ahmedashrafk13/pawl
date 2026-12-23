import type { FastifyInstance, FastifyReply } from 'fastify';
import { z } from 'zod';
import type { Config } from '../config.ts';
import type { Db } from '../db.ts';
import { claimStep, completeStep, failStep, heartbeatStep, markNotExecuted } from '../engine/steps.ts';
import { claimTask, completeTask, failTask } from '../engine/tasks.ts';
import { Command, Payload, StepErrorInfo } from '../engine/types.ts';
import type { Notifier } from '../notifier.ts';

const Token = z.string().min(16).max(100);
const Names = z.array(z.string().max(200)).max(500);
const WaitMs = z.number().int().min(0).max(30_000).default(0);

const PollStep = z.object({ token: Token, worker: z.string().max(200), queue: z.string().max(200), names: Names, wait_ms: WaitMs });
const PollTask = z.object({
  token: Token, worker: z.string().max(200), queue: z.string().max(200), workflows: Names,
  cached: z.record(z.string(), z.number().int()).default({}), wait_ms: WaitMs,
});
const Registration = z.object({ worker: z.string().max(200), queue: z.string().max(200), workflows: Names, steps: Names });
const Params = z.object({ token: Token });

/** Aborts when the client hangs up, so we stop claiming work for it. */
export function hangup(reply: FastifyReply): AbortSignal {
  const ctl = new AbortController();
  reply.raw.on('close', () => { if (!reply.raw.writableEnded) ctl.abort(); });
  return ctl.signal;
}

export function workerApi(app: FastifyInstance, db: Db, notifier: Notifier, config: Config): void {
  async function longPoll<T>(
    kind: 'task' | 'step', queue: string, names: string[], waitMs: number, signal: AbortSignal,
    claim: () => Promise<T | null>, nameOf: (work: T) => string,
  ): Promise<T | null> {
    const deadline = Date.now() + waitMs;
    const wanted = new Set(names);
    while (!signal.aborted) {
      // Start listening before looking, or work that arrives in between is missed.
      const quit = new AbortController();
      const woken = notifier.waitForWork(kind, queue, wanted, deadline - Date.now(), AbortSignal.any([signal, quit.signal]));
      let work: T | null;
      try {
        work = await claim();
      } catch (err) {
        quit.abort();
        throw err;
      }
      if (work) {
        quit.abort();
        // A NOTIFY is collapsed per transaction; pass it on in case there is more.
        notifier.dispatch({ k: kind, q: queue, n: nameOf(work) });
        return work;
      }
      await woken;
      if (Date.now() >= deadline) return null;
    }
    return null;
  }

  app.post('/worker/register', async (req) => {
    const r = Registration.parse(req.body);
    await db.query(
      `INSERT INTO workers (id, queue, workflows, steps) VALUES ($1, $2, $3, $4)
       ON CONFLICT (id) DO UPDATE SET queue = $2, workflows = $3, steps = $4, last_seen = now()`,
      [r.worker, r.queue, r.workflows, r.steps],
    );
    return { ok: true };
  });

  app.post('/worker/poll/task', async (req, reply) => {
    const r = PollTask.parse(req.body);
    const task = await longPoll('task', r.queue, r.workflows, r.wait_ms, hangup(reply),
      () => claimTask(db, r, config.taskLeaseMs), (t) => t.workflow);
    return { task };
  });

  app.post('/worker/tasks/:token/complete', async (req) => {
    const { token } = Params.parse(req.params);
    const { commands } = z.object({ commands: z.array(Command).max(5_000) }).parse(req.body);
    return { outcome: await completeTask(db, token, commands) };
  });

  app.post('/worker/tasks/:token/fail', async (req) => {
    const { token } = Params.parse(req.params);
    await failTask(db, token, z.object({ error: StepErrorInfo }).parse(req.body).error);
    return { ok: true };
  });

  app.post('/worker/poll/step', async (req, reply) => {
    const r = PollStep.parse(req.body);
    const step = await longPoll('step', r.queue, r.names, r.wait_ms, hangup(reply), () => claimStep(db, r), (s) => s.name);
    return { step };
  });

  app.post('/worker/steps/:token/complete', async (req) => {
    const { token } = Params.parse(req.params);
    return completeStep(db, token, z.object({ result: Payload }).parse(req.body).result);
  });

  app.post('/worker/steps/:token/fail', async (req) => {
    const { token } = Params.parse(req.params);
    return failStep(db, token, z.object({ error: StepErrorInfo }).parse(req.body).error);
  });

  app.post('/worker/steps/:token/not_executed', async (req) => {
    await markNotExecuted(db, Params.parse(req.params).token);
    return { ok: true };
  });

  app.post('/worker/steps/:token/heartbeat', async (req) => {
    await heartbeatStep(db, Params.parse(req.params).token);
    return { ok: true };
  });
}
