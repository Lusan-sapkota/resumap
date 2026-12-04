// A server that answers 429 with Retry-After: all starts pause, concurrency drops, then recovers. Run: node examples/rate-limit.ts
import { RateLimitError, resumap } from 'resumap';
import { sleep } from './_fake-api.ts';

let requests = 0;
const callApi = async (id: number) => {
  await sleep(20);
  if (++requests % 7 === 0) return new Response('slow down', { status: 429, headers: { 'retry-after': '1' } });
  return new Response(JSON.stringify({ id }), { status: 200 });
};

const run = await resumap(Array.from({ length: 24 }, (_, i) => i), async (id) => {
  const res = await callApi(id);
  if (res.status === 429) throw RateLimitError.from(res);
  return res.json() as Promise<{ id: number }>;
}, {
  concurrency: { max: 6, min: 1 },
  onEvent: (e) => {
    if (e.type === 'rate-pause') console.log(`429: pausing ${e.delayMs}ms, concurrency now ${e.concurrency}`);
  },
});
console.log(`ok=${run.ok}, ${run.results.length} results`);
