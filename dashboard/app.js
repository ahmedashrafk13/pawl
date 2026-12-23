// The dashboard is plain modules on purpose: no build step, nothing to install.
// Everything a model or a user produced is inserted as text, never as HTML.

const $ = (id) => document.getElementById(id);

function h(tag, props = {}, ...children) {
  const el = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (value === undefined || value === null || value === false) continue;
    if (key.startsWith('on')) el.addEventListener(key.slice(2), value);
    else if (key in el && typeof value !== 'string') el[key] = value;
    else el.setAttribute(key, value === true ? '' : value);
  }
  el.append(...present(children));
  return el;
}

/** Lets callers write `condition && element` and nest lists. */
const present = (children) => children.flat(Infinity).filter((c) => c !== null && c !== undefined && c !== false && c !== '');

function s(tag, attrs = {}, ...children) {
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (key.startsWith('on')) el.addEventListener(key.slice(2), value);
    else el.setAttribute(key, value);
  }
  el.append(...children);
  return el;
}

// -- API ---------------------------------------------------------------------

let token = sessionStorage.getItem('pawl-token');

async function api(path, body, signal) {
  const res = await fetch(path, {
    method: body === undefined ? 'GET' : 'POST',
    headers: { ...(body !== undefined && { 'content-type': 'application/json' }), ...(token && { authorization: `Bearer ${token}` }) },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal,
  });
  if (res.status === 401) {
    askForToken();
    throw new Error('This server needs an API token.');
  }
  const data = await res.json();
  if (!res.ok) throw new Error(data.message ?? `The server answered ${res.status}.`);
  return data;
}

let toastTimer;
function toast(message) {
  $('toast').textContent = message;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { $('toast').textContent = ''; }, 5000);
}

/** Runs an action from a button: disables it meanwhile, reports failure. */
const act = (fn) => async (event) => {
  const button = event.currentTarget;
  button.disabled = true;
  try {
    await fn(event);
  } catch (err) {
    toast(err.message);
  } finally {
    button.disabled = false;
  }
};

// -- words -------------------------------------------------------------------

const parse = (text) => {
  if (text === null || text === undefined) return undefined;
  try { return JSON.parse(text); } catch { return text; }
};
const pretty = (text) => {
  const value = parse(text);
  return typeof value === 'string' ? value : JSON.stringify(value, null, 2);
};
function span(ms) {
  if (ms < 1000) return `${Math.max(0, Math.round(ms))} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`;
  if (ms < 3_600_000) return `${Math.floor(ms / 60_000)} min ${Math.round((ms % 60_000) / 1000)} s`;
  if (ms < 172_800_000) return `${(ms / 3_600_000).toFixed(1)} h`;
  return `${Math.round(ms / 86_400_000)} days`;
}
const ago = (iso) => {
  const ms = Date.now() - new Date(iso);
  return ms < 10_000 ? 'now' : span(ms).replace(/ \d+ s$/, '').replace(/\.\d s$/, ' s');
};
const plural = (n, word) => `${n} ${word}${n === 1 ? '' : 's'}`;

const EVENT_WORDS = {
  RunStarted: 'Run started', RunCompleted: 'Run completed', RunFailed: 'Run failed', RunCancelled: 'Run cancelled',
  RunContinued: 'Continued in a new run', StepScheduled: 'scheduled', StepCompleted: 'completed', StepFailed: 'failed',
  TimerStarted: 'Timer set', TimerFired: 'Timer fired', InterruptRaised: 'Asked a person', InterruptResolved: 'Person answered',
  ChildStarted: 'started as a child run', ChildCompleted: 'child completed', ChildFailed: 'child failed',
  CheckpointRecorded: 'Checkpoint', PatchRecorded: 'Patch marker', CommandCancelled: 'Withdrew command',
  SignalReceived: 'Signal received', CancelRequested: 'Cancel requested',
};

function describe(event, names) {
  const words = EVENT_WORDS[event.type] ?? event.type;
  if (/^(Step|Child)/.test(event.type)) return `${names.get(event.cmd_id) ?? 'step'} ${words}`;
  if (event.type === 'CheckpointRecorded') return `${words}: ${event.data.label}`;
  if (event.type === 'SignalReceived') return `${words}: ${event.data.name}`;
  if (event.type === 'CommandCancelled') return `Withdrew ${names.get(event.data.target) ?? `command ${event.data.target}`}`;
  if (event.type === 'InterruptResolved' && event.data.actor) return `${words}: ${event.data.actor}`;
  return words;
}

// -- run list ----------------------------------------------------------------

let current; // the open run: { id, events, detail, selected }

const lampOf = (r) => (r.status === 'running' && r.waiting ? 'waiting' : r.status);

async function refreshList() {
  const status = $('status').value;
  const [{ runs }, stats] = await Promise.all([api(`/api/runs?limit=100${status ? `&status=${status}` : ''}`), api('/api/stats')]);
  const total = Object.values(stats.runs).reduce((a, b) => a + b, 0);
  const lost = (stats.attempts.lost ?? 0) + (stats.attempts.timed_out ?? 0);
  $('totals').replaceChildren(...[
    [total, plural(total, 'run').replace(/^\d+/, '')], [stats.workers, stats.workers === 1 ? ' worker' : ' workers'],
    [lost, lost === 1 ? ' lost attempt recovered' : ' lost attempts handled'],
  ].map(([n, label]) => h('span', {}, h('b', {}, String(n)), label)),
  ...(stats.waiting_on_human ? [h('span', { class: 'lit' }, h('b', {}, String(stats.waiting_on_human)), ' waiting for a person')] : []));

  $('runs').replaceChildren(...runs.map((r) => {
    const [note, tone] = r.waiting ? ['Waiting for a person', 'lit']
      : r.task_error ? [`Stuck: ${r.task_error.type}`, 'bad']
        : r.lost_attempts ? [`${plural(r.steps, 'step')}, survived ${r.lost_attempts} ${r.lost_attempts === 1 ? 'crash' : 'crashes'}`, '']
          : [r.forked_from ? `${plural(r.steps, 'step')}, forked` : r.parent_run_id ? `${plural(r.steps, 'step')}, child run` : plural(r.steps, 'step'), ''];
    return h('li', {}, h('a', { href: `#${r.id}`, 'aria-current': current?.id === r.id && 'true' },
      h('span', { class: `lamp ${lampOf(r)}`, role: 'img', 'aria-label': lampOf(r) }),
      h('span', { class: 'name' }, r.workflow), h('span', { class: 'when' }, ago(r.created_at)),
      h('span', { class: `note ${tone}` }, note)));
  }));
  if (!current) showEmpty(runs.length > 0, stats.workers > 0);
}

function showEmpty(hasRuns, hasWorkers) {
  $('main').replaceChildren(h('div', { class: 'empty' },
    h('h2', {}, hasRuns ? 'Pick a run to see its history' : 'Nothing has run yet'),
    !hasWorkers && h('p', {}, 'No worker is connected. Start one, then come back:'),
    !hasWorkers && h('pre', {}, 'pawl worker examples.refund_agent examples.analyst_graph'),
    hasWorkers && !hasRuns && h('p', {}, 'A worker is ready. Start a run to watch it move.')));
}

// -- one run -----------------------------------------------------------------

let following;

async function openRun(id) {
  following?.abort();
  following = new AbortController();
  const { signal } = following;
  if (!id) {
    current = undefined;
    refreshList().catch((e) => toast(e.message));
    return;
  }
  current = { id, events: [], detail: undefined, selected: undefined };
  const mine = current;
  let wait = 0;
  while (!signal.aborted) {
    try {
      const after = mine.events.at(-1)?.seq ?? 0;
      const { events } = await api(`/api/runs/${id}/events?after=${after}&wait_ms=${wait}`, undefined, signal);
      mine.events.push(...events);
      mine.detail = await api(`/api/runs/${id}`, undefined, signal);
      mine.skew = new Date(mine.detail.run.now) - Date.now();
      refreshRun();
      if (wait === 0) refreshList().catch(() => {});
      const open = mine.detail.run.status === 'running';
      wait = open ? (mine.detail.attempts.some((a) => !a.ended_at) ? 1000 : 10_000) : 30_000;
    } catch (err) {
      if (signal.aborted) return;
      if (!mine.detail) {
        $('main').replaceChildren(h('div', { class: 'empty' }, h('h2', {}, 'This run could not be opened'), h('p', {}, err.message)));
        return;
      }
      await new Promise((r) => setTimeout(r, 1000)); // control plane restarting: keep the last picture, try again
    }
  }
}

function namesOf(events) {
  const names = new Map();
  for (const e of events) {
    if (e.type === 'StepScheduled') names.set(e.cmd_id, e.data.name);
    else if (e.type === 'ChildStarted') names.set(e.cmd_id, e.data.workflow);
    else if (e.type === 'TimerStarted') names.set(e.cmd_id, 'timer');
    else if (e.type === 'InterruptRaised') names.set(e.cmd_id, 'question');
  }
  return names;
}

/**
 * Rebuilds the page only when a poll brought something new. Otherwise a click
 * could land on a button that is replaced between press and release.
 */
function refreshRun() {
  const { detail, selected } = current;
  const { now, ...run } = detail.run;
  const moving = detail.attempts.some((a) => !a.ended_at);
  const shown = JSON.stringify([{ ...detail, run }, selected]);
  if (shown === current.shown && !moving) {
    if (!run.closed_at) $('main').querySelector('[data-elapsed]').textContent = span(new Date(now) - new Date(run.created_at));
    return;
  }
  if (draw()) current.shown = shown;
}

/** Returns whether it drew. */
function draw() {
  // Redrawing would throw away what someone is typing, or a button mid-press.
  if ($('main').querySelector('.dirty')) return false;
  const { detail, events } = current;
  const { run } = detail;
  const focus = document.activeElement?.dataset?.key;
  const scroll = $('main').querySelector('.log')?.scrollTop;
  const names = namesOf(events);
  const waiting = detail.interrupts.filter((i) => i.status === 'pending');
  const state = run.status === 'running' && waiting.length ? 'waiting' : run.status;
  const words = { waiting: 'waiting for a person', continued: 'continued in a new run' };
  const link = (id, text) => h('a', { href: `#${id}` }, text);
  const now = new Date(run.closed_at ?? Date.now() + current.skew);
  const lost = detail.attempts.filter((a) => a.outcome === 'lost' || a.outcome === 'timed_out').length;
  const error = run.error ?? run.task_error;

  $('main').replaceChildren(...present([
    h('div', { class: 'head' },
      h('h2', {}, run.workflow), h('span', { class: `state ${state}` }, words[state] ?? state),
      run.status === 'running' && h('div', { class: 'actions' },
        h('button', { onclick: act(() => api(`/api/runs/${run.id}/cancel`, {})), disabled: run.cancel_requested, title: 'The workflow gets a chance to clean up' },
          run.cancel_requested ? 'Cancelling' : 'Cancel'),
        h('button', { class: 'danger', onclick: act(() => confirmTerminate(run.id)) }, 'Terminate'))),
    h('p', { class: 'facts' },
      h('span', {}, run.id), h('span', { 'data-elapsed': true }, span(now - new Date(run.created_at))), h('span', {}, plural(run.last_seq, 'event')),
      lost > 0 && h('span', {}, `${plural(lost, 'attempt')} lost to crashes`),
      run.parent_run_id && link(run.parent_run_id, 'Open parent'),
      run.forked_from && link(run.forked_from, `Forked at event ${run.forked_at_seq}`),
      run.continued_from && link(run.continued_from, 'Open previous run'),
      run.continued_to && link(run.continued_to, 'Open next run'),
      detail.forks.map((f, i) => link(f.id, `Fork ${i + 1}, from event ${f.forked_at_seq}`))),
    error ? h('p', { class: 'outcome failed' }, `${run.error ? '' : 'Stuck, will keep retrying. '}${error.type}: ${error.message}`)
      : run.result && (typeof parse(run.result) === 'object' && parse(run.result) !== null
        ? h('pre', { class: 'result', tabindex: '0', 'aria-label': 'Result' }, pretty(run.result))
        : h('p', { class: 'outcome' }, pretty(run.result))),
    waiting.map((i) => ask(run.id, i)),
    h('div', { class: 'tape' }), legend(Boolean(run.forked_from)),
    h('div', { class: 'split' },
      h('section', { 'aria-label': 'History' }, h('h3', {}, 'History'), eventLog(events, names)),
      h('section', { class: 'inspect', 'aria-label': 'Details' }, inspector(events, detail, names)))]));

  drawTape($('main').querySelector('.tape'), events, detail, names, now);
  if (scroll) $('main').querySelector('.log').scrollTop = scroll;
  const controls = [...$('main').querySelectorAll('button, input, textarea, [data-key]')];
  for (const el of controls) el.dataset.key ??= el.getAttribute('aria-label') ?? el.textContent;
  if (focus) controls.find((el) => el.dataset.key === focus)?.focus({ preventScroll: true });
  return true;
}

function select(seq) {
  current.selected = seq;
  $('main').querySelector('.dirty')?.classList.remove('dirty');
  draw();
}

function eventLog(events, names) {
  const start = new Date(events[0].ts);
  return h('div', { class: 'log' }, events.map((e) => h('button', {
    'data-key': `e${e.seq}`, 'aria-pressed': String(current.selected === e.seq), onclick: () => select(e.seq),
  },
  h('span', { class: 'seq' }, String(e.seq)),
  h('span', { class: `what ${/Failed|Cancel/.test(e.type) ? 'bad' : /Interrupt/.test(e.type) ? 'lit' : ''}` }, describe(e, names)),
  h('span', { class: 'at' }, span(new Date(e.ts) - start)))));
}

const REPLACEABLE = new Set(['RunStarted', 'StepCompleted', 'InterruptResolved', 'SignalReceived', 'ChildCompleted']);
const EFFECTS = {
  none: 'none, safe to repeat', idempotent: 'idempotent, repeated with the same key',
  transactional: 'transactional, commits exactly once', at_most_once: 'at most once, never repeated blindly',
};

function inspector(events, detail, names) {
  const event = events.find((e) => e.seq === current.selected);
  if (!event) return [h('h3', {}, 'Details'), h('p', { class: 'facts' }, 'Choose a lane or an event to see its data.')];
  const step = detail.steps.find((x) => x.cmd_id === event.cmd_id && /^Step/.test(event.type));
  const attempts = step ? detail.attempts.filter((a) => a.cmd_id === step.cmd_id) : [];
  const child = detail.children.find((c) => c.parent_cmd_id === event.cmd_id && /^Child/.test(event.type));
  const input = step && events.find((e) => e.type === 'StepScheduled' && e.cmd_id === step.cmd_id);
  const outcomes = { completed: 'completed', failed: 'raised an error', lost: 'worker died', timed_out: 'ran out of time', cancelled: 'cancelled' };
  const showInput = input && input.seq !== event.seq;
  const closed = /^Run(Completed|Failed|Cancelled|Continued)$/.test(event.type);
  return [
    h('h3', {}, describe(event, names)),
    h('dl', {},
      h('dt', {}, 'Event'), h('dd', {}, `${event.seq}, ${event.type}`),
      h('dt', {}, 'Time'), h('dd', {}, new Date(event.ts).toLocaleString()),
      step && [h('dt', {}, 'Effect'), h('dd', {}, EFFECTS[step.effect])],
      child && [h('dt', {}, 'Child run'), h('dd', {}, h('a', { href: `#${child.id}` }, child.id))],
      event.data.error && [h('dt', {}, 'Error'), h('dd', {}, `${event.data.error.type}: ${event.data.error.message}`)],
      event.data.overridden && [h('dt', {}, 'Note'), h('dd', {}, 'Result replaced when this run was forked')]),
    showInput && [h('h4', {}, 'Input'), h('pre', { tabindex: '0' }, pretty(input.payload))],
    event.payload !== null && [
      h('h4', {}, showInput ? 'Result' : { StepScheduled: 'Input', RunStarted: 'Input', CheckpointRecorded: 'State' }[event.type] ?? 'Data'),
      h('pre', { tabindex: '0' }, pretty(event.payload))],
    attempts.length > 0 && [h('h4', {}, 'Attempts'), h('ol', { class: 'attempts' }, attempts.map((a) =>
      h('li', { class: a.outcome ?? '' },
        `${a.attempt}. ${a.mode === 'reconcile' ? 'Checked whether it had happened, ' : ''}${outcomes[a.outcome] ?? 'running'}`
        + `${a.ended_at ? ` after ${span(new Date(a.ended_at) - new Date(a.started_at))}` : ''} on ${a.worker}`)))],
    !closed && forkForm(event),
  ];
}

function forkForm(event) {
  const canReplace = REPLACEABLE.has(event.type);
  const original = canReplace ? pretty(event.payload) : '';
  const isText = typeof parse(event.payload) === 'string';
  const box = h('textarea', {
    'aria-label': 'Result to use in the fork', spellcheck: false,
    oninput: (e) => e.target.classList.toggle('dirty', e.target.value !== original),
  });
  box.value = original;
  return h('div', { class: 'fork' },
    h('h4', {}, 'Fork from here'),
    h('p', {}, `A new run continues from this event. Work finished before it is kept, not repeated.${canReplace ? ' Edit the data to see what would have happened instead.' : ''}`),
    canReplace && box,
    h('button', {
      onclick: act(async () => {
        const body = { at_seq: event.seq };
        if (canReplace && box.value !== original) {
          if (!isText) {
            try { JSON.parse(box.value); } catch { throw new Error('The edited data is not valid JSON.'); }
          }
          body.override_json = isText ? JSON.stringify(box.value) : box.value;
        }
        box.classList.remove('dirty');
        const { id } = await api(`/api/runs/${current.id}/fork`, body);
        location.hash = id;
      }),
    }, 'Fork'));
}

// -- questions for a person ----------------------------------------------------

function ask(runId, interrupt) {
  const payload = parse(interrupt.payload);
  const resolve = (value) => act(async () => {
    await api(`/api/runs/${runId}/interrupts/${interrupt.cmd_id}/resolve`, { kind: interrupt.kind, value, actor: 'dashboard' });
    $('main').querySelector('.dirty')?.classList.remove('dirty');
    if (current?.id === runId) draw();
  });
  const dirty = (e) => e.target.classList.toggle('dirty', e.target.value !== '');
  const question = payload?.question ?? 'The workflow is waiting for an answer';

  if (interrupt.kind === 'unknown_outcome') {
    return h('section', { class: 'ask' }, h('h3', {}, question), h('p', {}, `${payload.why}. It cannot be undone, so it was not repeated.`),
      h('div', { class: 'answer' },
        h('button', { class: 'primary', onclick: resolve({ action: 'completed', result: null }) }, 'It happened'),
        h('button', { onclick: resolve({ action: 'retry' }) }, 'It did not, run it again'),
        h('button', { onclick: resolve({ action: 'fail' }) }, 'Mark as failed')));
  }
  if (payload?.options?.includes('approve')) {
    const note = h('input', { placeholder: 'Reason, if you deny it', 'aria-label': 'Reason', oninput: dirty });
    return h('section', { class: 'ask' }, h('h3', {}, question),
      payload.args && h('pre', {}, `${payload.tool} ${JSON.stringify(payload.args, null, 2)}`),
      h('div', { class: 'answer' },
        h('button', { class: 'primary', onclick: resolve({ action: 'approve' }) }, 'Approve'),
        h('button', { onclick: (e) => resolve({ action: 'deny', note: note.value })(e) }, 'Deny'), note));
  }
  const box = h('textarea', { 'aria-label': 'Answer, as JSON or plain text', oninput: dirty });
  return h('section', { class: 'ask' }, h('h3', {}, question), !payload?.question && h('pre', {}, pretty(interrupt.payload)),
    h('div', { class: 'answer' }, box, h('button', { class: 'primary', onclick: (e) => resolve(parse(box.value))(e) }, 'Send answer')));
}

// -- the tape ------------------------------------------------------------------

/**
 * A time axis that cuts out dead air. A run may work for two seconds and wait
 * three days for an approval; on a linear axis the work would be invisible.
 */
function timeScale(busy, start, end, width) {
  const merged = [];
  for (const [a, b] of [...busy].sort((x, y) => x[0] - y[0])) {
    const last = merged.at(-1);
    if (last && a <= last[1]) last[1] = Math.max(last[1], b);
    else merged.push([a, b]);
  }
  const active = merged.reduce((sum, [a, b]) => sum + b - a, 0) || 1;
  const limit = Math.max(1500, active * 0.35);
  const pieces = [];
  let at = start;
  for (const [a, b] of [...merged, [end, end]]) {
    if (a > at) pieces.push({ from: at, to: a, cut: a - at > limit });
    if (b > a) pieces.push({ from: a, to: b, cut: false });
    at = Math.max(at, b);
  }
  const cuts = pieces.filter((p) => p.cut).length;
  const cutWidth = Math.min(64, (width * 0.4) / Math.max(1, cuts));
  const linear = pieces.reduce((sum, p) => sum + (p.cut ? 0 : p.to - p.from), 0) || 1;
  let x = 0;
  for (const p of pieces) {
    p.x = x;
    p.w = p.cut ? cutWidth : ((p.to - p.from) / linear) * (width - cuts * cutWidth);
    x += p.w;
  }
  const scale = (t) => {
    const p = pieces.find((q) => t <= q.to) ?? pieces.at(-1);
    return p ? p.x + (p.to === p.from ? 0 : ((Math.max(t, p.from) - p.from) / (p.to - p.from)) * p.w) : 0;
  };
  return { scale, cuts: pieces.filter((p) => p.cut) };
}

/** A trace that was torn off: straight on the left, ragged on the right. */
const torn = (x, y, w, hgt) => {
  const e = x + Math.max(w, 7);
  return `M${x} ${y}H${e - 4}l4 ${hgt * 0.2}l-5 ${hgt * 0.2}l5 ${hgt * 0.2}l-5 ${hgt * 0.2}l3 ${hgt * 0.2}H${x}Z`;
};

function drawTape(host, events, detail, names, now) {
  const ms = (t) => new Date(t).getTime();
  const width = host.clientWidth;
  const label = width < 560 ? 108 : 178;
  const [row, top, inner] = [30, 34, 14];
  const end = Math.max(now.getTime(), ms(events.at(-1).ts));
  const start = ms(events[0].ts);
  const lanes = [];
  for (const e of events) {
    const kind = { StepScheduled: 'step', TimerStarted: 'timer', InterruptRaised: 'question', ChildStarted: 'child' }[e.type];
    if (!kind) continue;
    const done = events.find((o) => (o.cmd_id === e.cmd_id && o.seq > e.seq && /Completed|Failed|Fired|Resolved/.test(o.type))
      || (o.type === 'CommandCancelled' && o.data.target === e.cmd_id));
    lanes.push({ kind, event: e, done, from: ms(e.ts), to: done ? ms(done.ts) : end, name: names.get(e.cmd_id) });
  }
  const busy = events.map((e) => [ms(e.ts) - 30, ms(e.ts) + 30]);
  for (const a of detail.attempts) busy.push([ms(a.started_at), a.ended_at ? ms(a.ended_at) : end]);
  // A fork inherits finished steps: they have a result but were never attempted here.
  for (const l of lanes) l.kept = l.kind === 'step' && l.done !== undefined && !detail.attempts.some((a) => a.cmd_id === l.event.cmd_id);
  for (const l of lanes) if (l.kind === 'child' || l.kept) busy.push([l.from, l.to]);
  const { scale, cuts } = timeScale(busy.map(([a, b]) => [Math.max(a, start), Math.min(b, end)]), start, end, width - label - 18);
  const x = (t) => label + scale(Math.min(Math.max(t, start), end));
  const height = top + Math.max(1, lanes.length) * row + 8;
  const svg = s('svg', { viewBox: `0 0 ${width} ${height}`, height, role: 'group', 'aria-label': 'Timeline of steps and attempts' });

  for (const c of cuts) {
    const [a, b] = [label + c.x, label + c.x + c.w];
    svg.append(s('rect', { class: 'cut', x: a, y: 0, width: c.w, height }));
    for (const edge of [a, b]) {
      let d = `M${edge} 0`;
      for (let y = 0; y < height; y += 8) d += `l3 4l-3 4`;
      svg.append(s('path', { class: 'cut-edge', d }));
    }
    svg.append(s('text', { x: (a + b) / 2 + 2, y: 21, 'text-anchor': 'middle' }, span(c.to - c.from)));
  }
  lanes.forEach((_, i) => svg.append(s('line', { class: 'grid', x1: 0, x2: width, y1: top + i * row, y2: top + i * row })));
  svg.append(s('text', { x: 14, y: 21 }, span(end - start)));

  // Checkpoints sit on the top edge, where a chart recorder prints its marks.
  for (const e of events) {
    if (e.type !== 'CheckpointRecorded') continue;
    const cx = x(ms(e.ts));
    svg.append(s('path', { class: 'mark', d: `M${cx - 5} 24h10l-5 8z`, onclick: () => select(e.seq) },
      s('title', {}, `Checkpoint: ${e.data.label}`)));
  }

  lanes.forEach((lane, i) => {
    const y = top + i * row;
    const attempts = lane.kind === 'step' ? detail.attempts.filter((a) => a.cmd_id === lane.event.cmd_id) : [];
    const target = lane.done && lane.done.type !== 'CommandCancelled' ? lane.done.seq : lane.event.seq;
    const selected = current.selected !== undefined && [lane.event.seq, lane.done?.seq].includes(current.selected);
    const crashed = attempts.filter((a) => a.outcome === 'lost' || a.outcome === 'timed_out').length;
    const about = `${lane.name}, ${span(lane.to - lane.from)}${crashed ? `, ${crashed} lost` : ''}${lane.done ? '' : ', still open'}`;
    const g = s('g', {
      class: `lane ${selected ? 'selected' : ''}`, tabindex: 0, role: 'button', 'aria-label': about, 'data-key': `l${lane.event.cmd_id}`,
      onclick: () => select(target),
      onkeydown: (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); select(target); } },
    }, s('title', {}, about), s('rect', { class: 'hit', x: 1, y: y + 1, width: width - 2, height: row - 2 }));
    const room = Math.floor((label - 22) / 7.4);
    g.append(s('text', { class: 'lane-name', x: 14, y: y + 20 }, lane.name.length > room ? `${lane.name.slice(0, room - 1)}…` : lane.name));
    const by = y + (row - inner) / 2;
    if (lane.kind === 'timer' || lane.kind === 'question') {
      const mid = y + row / 2;
      g.append(s('line', { class: `wait ${lane.kind}`, x1: x(lane.from), x2: x(lane.to), y1: mid, y2: mid }));
      if (lane.done) g.append(s('circle', { class: `wait-end ${lane.kind}`, cx: x(lane.to), cy: mid, r: 4 }));
    } else if (lane.kind === 'child') {
      const state = !lane.done ? 'open' : lane.done.type === 'ChildCompleted' ? 'completed' : 'failed';
      g.append(s('rect', { class: `bar ${state}`, x: x(lane.from), y: by + 3, width: Math.max(3, x(lane.to) - x(lane.from)), height: inner - 6 }));
    }
    if (lane.kept) g.append(s('rect', { class: 'bar kept', x: x(lane.from), y: by, width: Math.max(3, x(lane.to) - x(lane.from)), height: inner }));
    for (const a of attempts) {
      const [ax, bx] = [x(ms(a.started_at)), x(a.ended_at ? ms(a.ended_at) : end)];
      const state = a.outcome ?? 'open';
      g.append(state === 'lost' || state === 'timed_out'
        ? s('path', { class: `bar ${state}`, d: torn(ax, by, bx - ax, inner) })
        : s('rect', { class: `bar ${state}`, x: ax, y: by, width: Math.max(3, bx - ax), height: inner }));
    }
    svg.append(g);
  });
  host.replaceChildren(svg);
}

function legend(forked) {
  const key = (shape, text) => h('span', {}, s('svg', { viewBox: '0 0 26 12', 'aria-hidden': 'true' }, shape), text);
  return h('div', { class: 'legend' },
    key(s('rect', { class: 'bar completed', width: 26, height: 12 }), 'Completed'),
    key(s('path', { class: 'bar lost', d: torn(0, 0, 26, 12) }), 'Worker died'),
    key(s('rect', { class: 'bar failed', x: 1, y: 1, width: 24, height: 10 }), 'Raised an error'),
    key(s('rect', { class: 'bar open', width: 26, height: 12 }), 'Running'),
    key(s('line', { class: 'wait', x1: 0, x2: 26, y1: 6, y2: 6 }), 'Waiting for a person'),
    key(s('path', { class: 'mark', d: 'M8 2h10l-5 8z' }), 'Checkpoint'),
    forked && key(s('rect', { class: 'bar kept', width: 26, height: 12 }), 'Kept from the original run'));
}

// -- dialogs -------------------------------------------------------------------

function dialog(...children) {
  $('dialog').replaceChildren(...children);
  $('dialog').showModal();
}
const closeButton = (text) => h('button', { type: 'button', onclick: () => $('dialog').close() }, text);

function confirmTerminate(id) {
  dialog(h('h2', {}, 'Terminate this run?'),
    h('p', {}, 'It stops at once and its cleanup code does not run. To let it clean up, use Cancel instead.'),
    h('div', { class: 'row' }, closeButton('Keep running'), h('button', {
      class: 'danger', onclick: act(async () => { await api(`/api/runs/${id}/terminate`, {}); $('dialog').close(); }),
    }, 'Terminate')));
}

const SAMPLES = {
  // The demo shop has desks A-2000 to A-2499. Each can be refunded only once.
  refund_agent: () => ({ message: `Order A-${2000 + Math.floor(Math.random() * 500)}: the desk motor died on day three. Please refund me.` }),
  analyst: () => ({ question: 'Which region grew fastest?' }),
};

async function startDialog() {
  const { workers } = await api('/api/workers');
  const names = [...new Set(workers.filter((w) => w.alive).flatMap((w) => w.workflows))].sort();
  if (!names.length) {
    dialog(h('h2', {}, 'No worker is connected'), h('p', {}, 'Runs need a worker that knows the workflow. Start one first:'),
      h('pre', {}, 'pawl worker examples.refund_agent examples.analyst_graph'), h('div', { class: 'row' }, closeButton('Close')));
    return;
  }
  const input = h('textarea', { id: 'input', spellcheck: false });
  const fill = (name) => { input.value = JSON.stringify(SAMPLES[name]?.() ?? {}, null, 2); };
  const pick = h('select', { id: 'workflow', onchange: (e) => fill(e.target.value) }, names.map((n) => h('option', {}, n)));
  if (names.includes('refund_agent')) pick.value = 'refund_agent';
  fill(pick.value);
  dialog(h('h2', {}, 'Start a run'), h('label', { for: 'workflow' }, 'Workflow'), pick, h('label', { for: 'input' }, 'Input, as JSON'), input,
    h('div', { class: 'row' }, closeButton('Close'), h('button', {
      class: 'primary', onclick: act(async () => {
        try { JSON.parse(input.value); } catch { throw new Error('The input is not valid JSON.'); }
        const { id } = await api('/api/runs', { workflow: pick.value, input_json: input.value });
        $('dialog').close();
        location.hash = id;
      }),
    }, 'Start')));
}

function askForToken() {
  if ($('dialog').open) return;
  const field = h('input', { id: 'token', type: 'password', autocomplete: 'off' });
  dialog(h('h2', {}, 'API token'), h('label', { for: 'token' }, 'The value of PAWL_API_TOKEN on the server'), field,
    h('div', { class: 'row' }, h('button', {
      class: 'primary', onclick: () => { token = field.value; sessionStorage.setItem('pawl-token', token); location.reload(); },
    }, 'Continue')));
}

// -- go ------------------------------------------------------------------------

$('start').addEventListener('click', act(startDialog));
$('status').addEventListener('change', () => refreshList().catch((e) => toast(e.message)));
addEventListener('hashchange', () => openRun(location.hash.slice(1)));
let resizing;
addEventListener('resize', () => {
  clearTimeout(resizing);
  resizing = setTimeout(() => current?.detail && draw(), 150);
});
openRun(location.hash.slice(1));
setInterval(() => { if (!document.hidden) refreshList().catch(() => {}); }, 2000);
