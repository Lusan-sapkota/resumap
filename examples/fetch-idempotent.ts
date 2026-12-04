// Real fetch against a local server that rate-limits and honours Idempotency-Key. Run: node examples/fetch-idempotent.ts
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { RateLimitError, resumap } from 'resumap';

const charged = new Map<string, string>(); // Idempotency-Key -> response
let hits = 0;
const server = createServer((req, res) => {
  if (++hits % 5 === 0) { res.writeHead(429, { 'retry-after': '1' }).end(); return; }
  const key = String(req.headers['idempotency-key']);
  if (!charged.has(key)) charged.set(key, JSON.stringify({ charge: charged.size + 1 }));
  res.writeHead(200).end(charged.get(key));
});
await new Promise<void>((r) => server.listen(0, r));
const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

const run = await resumap(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'], async (invoice, { signal, idempotencyKey }) => {
  const res = await fetch(`${base}/charge/${invoice}`, { method: 'POST', signal, headers: { 'Idempotency-Key': idempotencyKey } });
  if (res.status === 429) throw RateLimitError.from(res);
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return (await res.json()) as { charge: number };
}, { concurrency: 3, timeoutMs: 5000, key: (x) => x });

console.log(`ok=${run.ok}; server created ${charged.size} charges for ${run.results.length} invoices (retries never double-charge)`);
server.close();
