import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import {
  cancelRun, forkRun, resolveInterrupt, signalRun, startRun, terminateRun,
} from '../src/engine/runs.ts';
import { claimStep, completeStep, expireStep, failStep, heartbeatStep, markNotExecuted } from '../src/engine/steps.ts';
import { claimTask, completeTask, failTask } from '../src/engine/tasks.ts';
import { Command, EngineError } from '../src/engine/types.ts';
import { advance, expireAll, history, runRow, step, takeStep, takeTask, token, type World, world } from './helpers.ts';

let w: World;
before(async () => { w = await world(); });
after(() => w.close());

let n = 0;
/** Every test uses its own workflow name, so tests cannot steal each other's work. */
async function begin(input = '{}') {
  const workflow = `wf${++n}`;
  const { id } = await startRun(w.db, { workflow, queue: 'default', input });
  return { id, workflow };
}
const code = (c: string) => (e: unknown) => e instanceof EngineError && e.code === c;
const complete = (payload = '"done"') => Command.parse({ type: 'complete', payload });

/** Schedules one step and hands it to a worker. */
async function leased(extra: Record<string, unknown> = {}) {
  const run = await begin();
  await advance(w.db, [step(1, extra)], run.workflow);
  const s = await takeStep(w.db);
  assert.equal(s?.run_id, run.id);
  return { ...run, step: s! };
}
const reclaim = async () => { await w.scheduler.expireLeases(); return takeStep(w.db, 'w2'); };

describe('starting runs', () => {
  test('an idempotency key starts one run, however many callers race', async () => {
    const start = () => startRun(w.db, { workflow: 'once', queue: 'default', input: '1', idempotencyKey: 'k' });
    const all = await Promise.all(Array.from({ length: 6 }, start));
    assert.equal(new Set(all.map((r) => r.id)).size, 1);
    assert.equal(all.filter((r) => r.created).length, 1);
    await terminateRun(w.db, all[0]!.id, 'cleanup');
  });

  test('payload bytes are stored untouched', async () => {
    const input = '{"b":1,"a":2,"big":9223372036854775807,"nul":"\\u0000","f":1.0}';
    const run = await begin(input);
    const t = await takeTask(w.db, run.workflow);
    assert.equal(t.events[0]!.payload, input);
  });
});

describe('fencing and duplicates', () => {
  test('one step goes to one worker', async () => {
    const run = await begin();
    await advance(w.db, [step(1)], run.workflow);
    const got = await Promise.all(Array.from({ length: 6 }, () => takeStep(w.db)));
    assert.equal(got.filter(Boolean).length, 1);
    await completeStep(w.db, got.find(Boolean)!.token, '1');
  });

  test('polling again with the same token returns the same step, not a second one', async () => {
    const run = await begin();
    await advance(w.db, [step(1), step(2)], run.workflow);
    const t = token();
    const [a, b] = [await takeStep(w.db, 'w', t), await takeStep(w.db, 'w', t)];
    assert.deepEqual([a!.cmd_id, a!.attempt], [b!.cmd_id, b!.attempt]);
    const race = token();
    const both = await Promise.all([takeStep(w.db, 'w', race), takeStep(w.db, 'w', race)]);
    assert.equal(new Set(both.filter(Boolean).map((s) => s!.cmd_id)).size, 1);
    await terminateRun(w.db, run.id, 'cleanup');
  });

  test('reporting twice records once', async () => {
    const { id, step: s } = await leased();
    assert.deepEqual(await completeStep(w.db, s.token, '1'), { duplicate: false });
    assert.deepEqual(await completeStep(w.db, s.token, '1'), { duplicate: true });
    assert.equal((await history(w.db, id)).filter((t) => t === 'StepCompleted').length, 1);
  });

  test('a worker that lost its step to another cannot report', async () => {
    const { step: old } = await leased();
    await expireAll(w.db);
    const fresh = await reclaim();
    assert.equal(fresh!.attempt, 2);
    assert.equal(fresh!.idempotency_key, old.idempotency_key);
    await assert.rejects(completeStep(w.db, old.token, '"zombie"'), code('stale_lease'));
    await assert.rejects(failStep(w.db, old.token, { type: 'E', message: '', retryable: true }), code('stale_lease'));
    await assert.rejects(heartbeatStep(w.db, old.token), code('stale_lease'));
    await completeStep(w.db, fresh!.token, '"fresh"');
  });

  test('a late report still counts while nobody else has the step', async () => {
    const { step: s } = await leased();
    await expireAll(w.db);
    await w.scheduler.expireLeases();
    assert.deepEqual(await completeStep(w.db, s.token, '1'), { duplicate: false });
    assert.equal(await takeStep(w.db), null);
  });

  test('a heartbeat that wins the race keeps the lease', async () => {
    const { id, step: s } = await leased();
    await heartbeatStep(w.db, s.token);
    await expireStep(w.db, id, 1); // scheduler acting on stale information
    await completeStep(w.db, s.token, '1');
  });

  test('two workers cannot both advance a run', async () => {
    const run = await begin();
    const old = await takeTask(w.db, run.workflow);
    await w.db.query(`UPDATE runs SET task_expires_at = now() - interval '1 s' WHERE id = $1`, [run.id]);
    await w.scheduler.expireLeases();
    const fresh = await takeTask(w.db, run.workflow);
    await assert.rejects(completeTask(w.db, old.token, [step(1)]), code('stale_lease'));
    assert.equal(await completeTask(w.db, fresh.token, [complete()]), 'applied');
    assert.equal(await completeTask(w.db, fresh.token, [complete()]), 'duplicate');
    assert.deepEqual(await history(w.db, run.id), ['RunStarted', 'RunCompleted']);
  });

  test('the database itself refuses a second outcome', async () => {
    const { id, step: s } = await leased();
    await completeStep(w.db, s.token, '1');
    await assert.rejects(
      w.db.query(`INSERT INTO events (run_id, seq, type, cmd_id, ts) VALUES ($1, 99, 'StepFailed', 1, now())`, [id]),
      /events_one_outcome/,
    );
  });
});

describe('what a lost worker means depends on the effect', () => {
  const lose = async (extra: Record<string, unknown>) => {
    const run = await leased(extra);
    await expireAll(w.db);
    await w.scheduler.expireLeases();
    return run;
  };
  const pending = async (id: string) =>
    (await w.db.query(`SELECT * FROM interrupts WHERE run_id = $1 AND status = 'pending'`, [id])).rows;

  for (const effect of ['none', 'idempotent', 'transactional']) {
    test(`${effect}: run it again`, async () => {
      const { step: first } = await lose({ effect });
      const again = await takeStep(w.db);
      assert.deepEqual([again!.attempt, again!.mode, again!.idempotency_key], [2, 'execute', first.idempotency_key]);
      await completeStep(w.db, again!.token, '1');
    });
  }

  test('a step that keeps killing workers fails instead of looping forever', async () => {
    const { id } = await leased({ max_attempts: 2 });
    await expireAll(w.db);
    assert.equal((await reclaim())!.attempt, 2);
    await expireAll(w.db);
    assert.equal(await reclaim(), null);
    assert.equal((await history(w.db, id)).at(-1), 'StepFailed');
  });

  test('at_most_once with a probe: ask before repeating', async () => {
    const { id } = await lose({ effect: 'at_most_once', reconcilable: true, max_attempts: 1 });
    const probe = await takeStep(w.db);
    assert.equal(probe!.mode, 'reconcile');
    await markNotExecuted(w.db, probe!.token);
    const retry = await takeStep(w.db);
    assert.equal(retry!.mode, 'execute');
    await completeStep(w.db, retry!.token, '1');
    assert.equal((await history(w.db, id)).filter((t) => t === 'StepCompleted').length, 1);
  });

  test('at_most_once without a probe: a human decides', async () => {
    for (const [answer, last] of [
      ['{"action":"completed","result":7}', 'StepCompleted'], ['{"action":"fail"}', 'StepFailed'],
    ] as const) {
      const { id } = await lose({ effect: 'at_most_once' });
      assert.equal(await takeStep(w.db), null, 'must not be handed out again');
      assert.equal((await pending(id))[0].kind, 'unknown_outcome');
      await assert.rejects(resolveInterrupt(w.db, id, 1, { kind: 'unknown_outcome', value: '{}', actor: 'a' }), code('bad_resolution'));
      await resolveInterrupt(w.db, id, 1, { kind: 'unknown_outcome', value: answer, actor: 'a' });
      assert.equal((await history(w.db, id)).at(-1), last);
    }
  });

  test('at_most_once: the lost worker reporting back withdraws the question', async () => {
    const { id, step: s } = await lose({ effect: 'at_most_once' });
    await completeStep(w.db, s.token, '"it did happen"');
    assert.equal((await pending(id)).length, 0);
    assert.equal((await history(w.db, id)).at(-1), 'StepCompleted');
  });
});

describe('workflow tasks', () => {
  test('a signal that lands while the workflow finishes is not dropped', async () => {
    const run = await begin();
    const t = await takeTask(w.db, run.workflow);
    await signalRun(w.db, run.id, { name: 's', payload: '1' });
    assert.equal(await completeTask(w.db, t.token, [complete()]), 'superseded');
    const again = await takeTask(w.db, run.workflow);
    assert.equal(again.events.at(-1)!.type, 'SignalReceived');
  });

  test('events that arrive mid-task schedule another task', async () => {
    const run = await begin();
    const t = await takeTask(w.db, run.workflow);
    await signalRun(w.db, run.id, { name: 's', payload: '1' });
    assert.equal(await completeTask(w.db, t.token, []), 'applied');
    assert.equal((await runRow(w.db, run.id)).task_state, 'ready');
  });

  test('a batch of commands is all or nothing', async () => {
    const run = await begin();
    const t = await takeTask(w.db, run.workflow);
    await assert.rejects(completeTask(w.db, t.token, [step(1), step(3)]), code('bad_commands'));
    assert.deepEqual(await history(w.db, run.id), ['RunStarted']);
  });

  test('a cached worker only receives what is new', async () => {
    const run = await begin();
    const t = await takeTask(w.db, run.workflow);
    await completeTask(w.db, t.token, [step(1)]);
    await signalRun(w.db, run.id, { name: 's', payload: '1' });
    const delta = await claimTask(w.db,
      { token: token(), worker: 'w', queue: 'default', workflows: [run.workflow], cached: { [run.id]: 1 } }, 60_000);
    assert.deepEqual(delta!.events.map((e) => e.type), ['StepScheduled', 'SignalReceived']);
    await terminateRun(w.db, run.id, 'cleanup');
  });

  test('bad workflow code parks the run with a reason instead of failing it', async () => {
    const run = await begin();
    const t = await takeTask(w.db, run.workflow);
    await failTask(w.db, t.token, { type: 'NonDeterminismError', message: 'x', retryable: true });
    const row = await runRow(w.db, run.id);
    assert.deepEqual([row.status, row.task_state, row.task_error.type], ['running', 'ready', 'NonDeterminismError']);
    assert.ok(row.task_ready_at > row.created_at);
  });
});

describe('signals, interrupts, timers, children', () => {
  test('signals deduplicate by key', async () => {
    const run = await begin();
    const send = () => signalRun(w.db, run.id, { name: 's', payload: '1', dedupeKey: 'k' });
    const all = await Promise.all([send(), send(), send()]);
    assert.equal(all.filter((r) => !r.duplicate).length, 1);
  });

  test('when two reviewers answer at once, exactly one wins', async () => {
    const run = await begin();
    await advance(w.db, [Command.parse({ type: 'interrupt', cmd_id: 1, payload: '"ok?"' })], run.workflow);
    const answer = (actor: string) => resolveInterrupt(w.db, run.id, 1, { kind: 'workflow', value: `"${actor}"`, actor });
    const all = await Promise.allSettled([answer('a'), answer('b'), answer('c')]);
    assert.equal(all.filter((r) => r.status === 'fulfilled').length, 1);
    assert.equal((await history(w.db, run.id)).filter((t) => t === 'InterruptResolved').length, 1);
  });

  test('a timer fires once even with several schedulers', async () => {
    const run = await begin();
    await advance(w.db, [Command.parse({ type: 'timer', cmd_id: 1, fire_at: Date.now() - 1000 })], run.workflow);
    await Promise.all([1, 2, 3].map(() => w.scheduler.fireTimers()));
    assert.deepEqual(await history(w.db, run.id), ['RunStarted', 'TimerStarted', 'TimerFired']);
  });

  test('a child result reaches the parent once, and closing a parent cancels children', async () => {
    const run = await begin();
    const child = (cmd_id: number) => Command.parse({ type: 'child', cmd_id, workflow: `${run.workflow}c`, input: '1' });
    await advance(w.db, [child(1), child(2)], run.workflow);
    await advance(w.db, [complete('42')], `${run.workflow}c`);
    await Promise.all([1, 2, 3].map(() => w.scheduler.deliverOutbox()));
    assert.equal((await history(w.db, run.id)).filter((t) => t === 'ChildCompleted').length, 1);
    await advance(w.db, [complete()], run.workflow);
    await w.scheduler.deliverOutbox();
    const { rows } = await w.db.query('SELECT status, cancel_requested FROM runs WHERE parent_run_id = $1 ORDER BY parent_cmd_id', [run.id]);
    assert.deepEqual(rows, [{ status: 'completed', cancel_requested: false }, { status: 'running', cancel_requested: true }]);
  });

  test('cancel is a request the workflow sees; terminate is immediate', async () => {
    const { id, step: s } = await leased();
    await cancelRun(w.db, id, 'why');
    await cancelRun(w.db, id, 'again');
    assert.equal((await history(w.db, id)).filter((t) => t === 'CancelRequested').length, 1);
    await terminateRun(w.db, id, 'now');
    await assert.rejects(completeStep(w.db, s.token, '1'), code('cancelled'));
    await assert.rejects(signalRun(w.db, id, { name: 's', payload: '1' }), code('run_closed'));
  });

  test('continue-as-new hands over unread signals and redirects new ones', async () => {
    const run = await begin();
    await advance(w.db, [Command.parse({ type: 'continue', input: '"next"', signals: [{ name: 'a', payload: '1' }] })], run.workflow);
    await signalRun(w.db, run.id, { name: 'b', payload: '2' });
    const next = (await runRow(w.db, run.id)).continued_to;
    assert.deepEqual(await history(w.db, next), ['RunStarted', 'SignalReceived', 'SignalReceived']);
  });
});

describe('fork', () => {
  test('finished work is kept, in-flight work is rescheduled, results can be replaced', async () => {
    const run = await begin();
    await advance(w.db, [step(1), step(2)], run.workflow);
    const first = await takeStep(w.db);
    await completeStep(w.db, first!.token, '"original"');
    const fork = await forkRun(w.db, run.id, 4, '"replaced"');
    const { rows } = await w.db.query('SELECT payload, data FROM events WHERE run_id = $1 AND seq = 4', [fork]);
    assert.deepEqual([rows[0].payload, rows[0].data.overridden], ['"replaced"', true]);
    const steps = await w.db.query('SELECT cmd_id, status FROM steps WHERE run_id = $1', [fork]);
    assert.deepEqual(steps.rows, [{ cmd_id: first!.cmd_id === 1 ? 2 : 1, status: 'ready' }]);
    const original = await w.db.query('SELECT payload FROM events WHERE run_id = $1 AND seq = 4', [run.id]);
    assert.equal(original.rows[0].payload, '"original"');
    await terminateRun(w.db, run.id, 'x');
    await terminateRun(w.db, fork, 'x');
  });

  test('refuses nonsense', async () => {
    const run = await begin();
    await advance(w.db, [complete()], run.workflow);
    await assert.rejects(forkRun(w.db, run.id, 2), code('bad_fork_point'));
    await assert.rejects(forkRun(w.db, run.id, 9), code('bad_fork_point'));
  });
});

test('concurrent writers never leave a gap or a duplicate in a history', async () => {
  const run = await begin();
  await Promise.all(Array.from({ length: 40 }, (_, i) => signalRun(w.db, run.id, { name: 's', payload: `${i}` })));
  const { rows } = await w.db.query('SELECT seq, ts FROM events WHERE run_id = $1 ORDER BY seq', [run.id]);
  assert.deepEqual(rows.map((r) => r.seq), Array.from({ length: 41 }, (_, i) => i + 1));
  assert.ok(rows.every((r, i) => i === 0 || r.ts >= rows[i - 1].ts));
});

test('claims respect the queue and the names a worker knows', async () => {
  const run = await begin();
  await advance(w.db, [step(1, { queue: 'gpu' })], run.workflow);
  assert.equal(await takeStep(w.db), null);
  assert.equal(await claimStep(w.db, { token: token(), worker: 'w', queue: 'gpu', names: ['other'] }), null);
  assert.ok(await claimStep(w.db, { token: token(), worker: 'w', queue: 'gpu', names: ['work'] }));
});
