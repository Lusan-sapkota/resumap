# resumap

[![npm](https://img.shields.io/npm/v/resumap)](https://www.npmjs.com/package/resumap)
[![CI](https://github.com/Lusan-sapkota/resumap/actions/workflows/ci.yml/badge.svg)](https://github.com/Lusan-sapkota/resumap/actions/workflows/ci.yml)
[![license](https://img.shields.io/npm/l/resumap)](LICENSE)
[![node](https://img.shields.io/node/v/resumap)](package.json)
[![types](https://img.shields.io/npm/types/resumap)](https://www.npmjs.com/package/resumap)
![dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)

A `Promise.all(items.map(fn))` replacement for expensive API calls. It caps concurrency and start rate, backs off on 429s, retries, and resumes after a crash without redoing finished work. Zero dependencies, ESM, Node >= 22.

```sh
npm i resumap
```

```ts
import { resumap, fileStore, RateLimitError } from 'resumap';

const run = await resumap(users, async (user, { signal, idempotencyKey }) => {
  const res = await fetch(url(user), { signal, headers: { 'Idempotency-Key': idempotencyKey } });
  if (res.status === 429) throw RateLimitError.from(res);
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}, {
  id: 'invoices-2026-12',        // same id = resume
  key: (user) => user.id,        // stable identity per item
  store: fileStore('./.resumap'),
  concurrency: { max: 10 },
  rate: { limit: 5, intervalMs: 1000 },
  retries: 3,
  timeoutMs: 10_000,
});

run.results;    // input order, restored results included, failed slots undefined
run.failed;     // { item, index, key, error, attempts }[]
run.skipped;    // completed in an earlier run
run.remaining;  // unfinished because of abort
```

`resumap` rejects only for setup errors (`DuplicateKeyError`, `LockError`, bad options) and `StoreError`. Item failures never reject.

## Options

| Option | Default | Meaning |
|---|---|---|
| `id` | random | Run identity. Required with `store`. |
| `key` | index | Unique, stable item identity. Required with `store`. |
| `fingerprint` | none | Reuse a stored result only if this still matches. |
| `store` | in-memory | `fileStore(dir)`, `memoryStore()`, or your own `Store`. |
| `concurrency` | `4` | Number or `{ max, min }`. |
| `rate` | none | `{ limit, intervalMs }` sliding window on starts. Retries count. |
| `retries` | `3` | Exponential backoff with full jitter (`backoff.baseMs`, `maxMs`). |
| `rateLimitRetries` | `5` | Separate allowance for `RateLimitError`. |
| `shouldRetry` | all errors | `(error, { attempt, key, index }) => boolean` |
| `timeoutMs` | none | Per attempt; throws a retryable `TimeoutError`. |
| `maxPauseMs` | `600000` | Cap on any single 429 pause. `NaN` or negative `Retry-After` is ignored. |
| `signal` / `graceMs` | none / `5000` | Abort stops new starts; running tasks get `graceMs` to finish. |
| `lockStaleMs` | `30000` | A lock without heartbeat this long can be taken over. |
| `onProgress`, `onEvent` | none | `{ done, failed, skipped, total }`; events: `resumed`, `retry`, `rate-pause`, `item-done`, `item-failed`, `shutdown`, `done`. |

A custom `Store` implements `lock`, `load` and `save`; see [examples/redis-store.ts](examples/redis-store.ts).

## Examples

Runnable with `node examples/<file>` (Node 22.18+ runs `.ts` directly; run `npm run build` first). In your own code import from `'resumap'`, as they do.

- [basic.ts](examples/basic.ts): concurrency, rate cap and retries over a flaky API.
- [rate-limit.ts](examples/rate-limit.ts): 429 with `Retry-After` pauses starts and lowers concurrency.
- [resume-after-crash.ts](examples/resume-after-crash.ts): interrupt a run, rerun the same `id`, finished items are skipped.
- [graceful-shutdown.ts](examples/graceful-shutdown.ts): SIGTERM stops new starts, saves what finished.
- [fetch-idempotent.ts](examples/fetch-idempotent.ts): real `fetch` against a local server that rate-limits and honours `Idempotency-Key`.
- [redis-store.ts](examples/redis-store.ts): a custom `Store` backed by Redis.

## Guarantees

- At-least-once, never exactly-once. A task may rerun if the process dies before its result is saved. `idempotencyKey` is identical across retries and restarts.
- `fileStore` appends one fsynced line per result and truncates a torn last line on load. Tested by SIGKILLing a real process at random times.
- One runner per `id`: exclusive lock file with heartbeats; stale locks are reclaimed so only one process wins. Checkpoint writes are fenced, so a process that lost its lock cannot save.
- A store failure stops new starts and rejects with `StoreError`.
- Duplicate keys are rejected before anything runs. No timers or abort listeners leak.

## Behavior and limits

- Same key, changed data: the stored result is reused. Pass `fingerprint` to rerun changed items.
- With a store, results must be strict JSON. `undefined`, `Date`, `Map`, class instances, `NaN` and cycles fail that item with a `SerializationError`.
- Failed items are not stored and rerun on resume.
- A 429 pauses all starts for `Retry-After` (seconds or HTTP date), halves concurrency once per pause, then regrows by one per successful streak.
- A timed-out task that ignores its signal keeps its concurrency slot until it settles. Its retry waits up to one more `timeoutMs` for it, then runs anyway, so a key can briefly be in flight twice. A task that never settles holds its slot for the whole run.
- If a process stalls longer than `lockStaleMs` (VM suspend, SIGSTOP, long GC), another process can take over and run the same keys while the first one's tasks are still running; the first stops at its next save or heartbeat. Raise `lockStaleMs` if that matters.
- `fileStore` needs a local filesystem (no NFS with skewed clocks) and reads its whole log on start.

## Recipes

```ts
// graceful shutdown
const ac = new AbortController();
for (const s of ['SIGTERM', 'SIGINT'] as const) process.once(s, () => ac.abort());
const run = await resumap(items, fn, { id, key, store, signal: ac.signal, graceMs: 10_000 });
if (run.aborted) console.log(`${run.remaining.length} left; rerun to resume`);

// throw if anything failed
if (!run.ok) throw new AggregateError(run.failed.map((f) => f.error));
```

## Comparison

`p-limit` and `p-queue` are smaller, mature, and the right choice if you only need a queue; they have no 429 handling or resume (`p-queue` does have an interval rate cap). `adaptive-promise-pool` adapts concurrency but does not checkpoint. `resumable-run` focuses on resuming. I haven't verified these against their latest releases or benchmarked anything, so check their READMEs.

## Development

```sh
npm ci && npm run typecheck && npm test
```

MIT
