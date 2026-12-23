/**
 * Crash points for the failure-injection suite.
 *
 * PAWL_FAULTS="step.complete.before_commit@2" kills the process the second time
 * that line is reached: no cleanup, no flushing, as close to `kill -9` as a
 * process can do to itself. With the variable unset this is one Map lookup.
 */
const armed = new Map<string, number>();
for (const spec of (process.env.PAWL_FAULTS ?? '').split(',').filter(Boolean)) {
  const [name, nth] = spec.split('@');
  armed.set(name!, Number(nth ?? 1));
}

export function fault(name: string): void {
  if (armed.size === 0) return;
  const left = armed.get(name);
  if (left === undefined) return;
  if (left > 1) {
    armed.set(name, left - 1);
    return;
  }
  process.stderr.write(`[fault] ${name}\n`);
  process.kill(process.pid, 'SIGKILL');
  // SIGKILL is not guaranteed to land before the next statement runs.
  for (;;) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 1000);
}
