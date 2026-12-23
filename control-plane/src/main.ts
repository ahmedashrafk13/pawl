import { loadConfig } from './config.ts';
import { createPool, migrate } from './db.ts';
import { Scheduler } from './engine/scheduler.ts';
import { buildServer } from './http/server.ts';
import { Notifier } from './notifier.ts';

const config = loadConfig();
const db = createPool(config.databaseUrl, config.poolSize);
const applied = await migrate(db);
if (applied.length) console.log(`migrated: ${applied.join(', ')}`);

const notifier = new Notifier(config.databaseUrl);
await notifier.start();
const scheduler = new Scheduler(db, notifier, config.tickMs);
scheduler.start();
const app = buildServer(db, notifier, config);
await app.listen({ host: config.host, port: config.port });
console.log(`pawl control plane on http://${config.host}:${config.port}`);

let stopping = false;
async function shutdown(): Promise<void> {
  if (stopping) return;
  stopping = true;
  await notifier.stop();
  await app.close();
  await scheduler.stop();
  await db.end();
}
process.on('SIGTERM', () => void shutdown());
process.on('SIGINT', () => void shutdown());
