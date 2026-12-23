import pg from 'pg';
import type { Tx } from './db.ts';

export const CHANNEL = 'pawl';

/** What a transaction announces when it commits. Lost messages are fine: the
 *  scheduler re-announces ready work every tick, so this is only a latency
 *  optimisation and never a correctness mechanism. */
export type Notice =
  | { k: 'task'; q: string; n: string }
  | { k: 'step'; q: string; n: string }
  | { k: 'run'; id: string };

export async function announce(tx: Tx, notice: Notice): Promise<void> {
  await tx.query('SELECT pg_notify($1, $2)', [CHANNEL, JSON.stringify(notice)]);
}

type Waiter = { kind: 'task' | 'step'; queue: string; names: Set<string>; wake: () => void };

export class Notifier {
  #url: string;
  #waiters = new Set<Waiter>();
  #watchers = new Map<string, Set<() => void>>();
  #client: pg.Client | undefined;
  #stopped = false;

  constructor(url: string) {
    this.#url = url;
  }

  async start(): Promise<void> {
    if (this.#stopped) return;
    const client = new pg.Client({ connectionString: this.#url });
    let retried = false;
    const retry = () => {
      if (retried || this.#stopped) return;
      retried = true;
      client.end().catch(() => {});
      setTimeout(() => void this.start(), 500).unref();
    };
    client.on('error', retry);
    client.on('end', retry);
    client.on('notification', (msg) => {
      if (msg.payload) this.dispatch(JSON.parse(msg.payload) as Notice);
    });
    try {
      await client.connect();
      await client.query(`LISTEN ${CHANNEL}`);
      this.#client = client;
    } catch {
      retry();
    }
  }

  async stop(): Promise<void> {
    this.#stopped = true;
    for (const w of [...this.#waiters]) w.wake();
    for (const set of this.#watchers.values()) for (const wake of [...set]) wake();
    await this.#client?.end().catch(() => {});
  }

  /** Wakes one waiting poller that can handle the work, not all of them. */
  dispatch(notice: Notice): void {
    if (notice.k === 'run') {
      for (const wake of [...(this.#watchers.get(notice.id) ?? [])]) wake();
      return;
    }
    for (const w of this.#waiters) {
      if (w.kind === notice.k && w.queue === notice.q && w.names.has(notice.n)) {
        this.#waiters.delete(w);
        w.wake();
        return;
      }
    }
  }

  waitForWork(kind: 'task' | 'step', queue: string, names: Set<string>, ms: number, signal: AbortSignal): Promise<void> {
    return this.#sleep(ms, signal, (wake) => {
      const waiter: Waiter = { kind, queue, names, wake };
      this.#waiters.add(waiter);
      return () => this.#waiters.delete(waiter);
    });
  }

  waitForRun(id: string, ms: number, signal: AbortSignal): Promise<void> {
    return this.#sleep(ms, signal, (wake) => {
      const set = this.#watchers.get(id) ?? new Set();
      this.#watchers.set(id, set.add(wake));
      return () => {
        set.delete(wake);
        if (set.size === 0) this.#watchers.delete(id);
      };
    });
  }

  #sleep(ms: number, signal: AbortSignal, register: (wake: () => void) => () => void): Promise<void> {
    if (this.#stopped || signal.aborted || ms <= 0) return Promise.resolve();
    return new Promise((resolve) => {
      const wake = () => {
        clearTimeout(timer);
        signal.removeEventListener('abort', wake);
        unregister();
        resolve();
      };
      const unregister = register(wake);
      const timer = setTimeout(wake, ms);
      signal.addEventListener('abort', wake, { once: true });
    });
  }
}
