// Child process for kill tests. argv: dir id n logFile
import { appendFileSync } from 'node:fs';
import { resumap, fileStore } from '../../dist/index.js';
const [dir, id, n, log, mode] = process.argv.slice(2);
const ac = new AbortController();
if (mode === 'graceful') for (const sig of ['SIGTERM', 'SIGINT']) process.once(sig, () => ac.abort());
const items = Array.from({ length: Number(n) }, (_, i) => ({ id: `item-${i}`, v: i }));
try {
  const run = await resumap(items, async (it, ctx) => {
    appendFileSync(log, `${it.id}\n`);
    await new Promise((r) => setTimeout(r, 5 + Math.random() * 15));
    return { v: it.v * 2, idem: ctx.idempotencyKey };
  }, { id, key: (x) => x.id, store: fileStore(dir), concurrency: 4, lockStaleMs: 300, signal: ac.signal, graceMs: 2000 });
  console.log(JSON.stringify({ ok: run.ok, aborted: run.aborted, remaining: run.remaining.length, done: run.succeeded.length + run.skipped.length, skipped: run.skipped.length, results: run.results.map((r) => r?.v) }));
} catch (e) { console.log(JSON.stringify({ error: e.code ?? String(e) })); process.exit(2); }
