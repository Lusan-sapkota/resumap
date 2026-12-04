// Concurrency + rate cap + retries over a flaky API. Run: node examples/basic.ts
import { resumap } from 'resumap';
import { fakeApi } from './_fake-api.ts';

const ids = Array.from({ length: 30 }, (_, i) => i);
const run = await resumap(ids, (id) => fakeApi(id, { failRate: 0.3 }), {
  concurrency: 5,
  rate: { limit: 10, intervalMs: 1000 },
  retries: 4,
  backoff: { baseMs: 20, maxMs: 200 },
  onProgress: ({ done, failed, total }) => process.stdout.write(`\r${done + failed}/${total}`),
});
console.log(`\nok=${run.ok} succeeded=${run.succeeded.length} failed=${run.failed.length}`);
for (const f of run.failed) console.log(`item ${f.item} failed after ${f.attempts} attempts: ${(f.error as Error).message}`);
