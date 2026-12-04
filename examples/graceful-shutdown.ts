// SIGTERM/Ctrl-C: stop new starts, let running tasks finish and save, report what is left. Run: node examples/graceful-shutdown.ts
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileStore, resumap } from 'resumap';
import { fakeApi } from './_fake-api.ts';

const dir = mkdtempSync(join(tmpdir(), 'resumap-demo-'));
const ac = new AbortController();
for (const sig of ['SIGTERM', 'SIGINT'] as const) process.once(sig, () => ac.abort());
setTimeout(() => process.kill(process.pid, 'SIGTERM'), 300); // simulate the orchestrator stopping us

const run = await resumap(Array.from({ length: 200 }, (_, i) => i), (n) => fakeApi(n), {
  id: 'shutdown-demo', key: String, store: fileStore(dir), concurrency: 4,
  signal: ac.signal, graceMs: 5000,
});
console.log(`aborted=${run.aborted}: ${run.succeeded.length} saved, ${run.remaining.length} left. Rerun with the same id to resume.`);
rmSync(dir, { recursive: true, force: true });
