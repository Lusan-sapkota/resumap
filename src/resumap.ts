import { createHash, randomUUID } from 'node:crypto';
import { AbortError, DuplicateKeyError, LockError, RateLimitError, ResumapError, SerializationError, StoreError, TimeoutError } from './errors.js';
import { memoryStore } from './memory-store.js';
import { Scheduler, type Slot } from './scheduler.js';
import { serialize } from './serialize.js';
import type { Failed, Progress, Remaining, ResumapEvent, ResumapOptions, RunResult, Succeeded, TaskFn } from './types.js';

const MAX_TIMER = 2 ** 31 - 1;
const int = (name: string, v: number, min: number, max = Infinity): number => {
  if (!Number.isInteger(v) || v < min || v > max) throw new RangeError(`${name} must be an integer in [${min}, ${max}], got ${v}`);
  return v;
};

export async function resumap<T, R>(items: readonly T[], fn: TaskFn<T, R>, options: ResumapOptions<T> = {}): Promise<RunResult<T, R>> {
  const o = options;
  const persistent = o.store !== undefined;
  if (persistent && !o.key) throw new TypeError('`key` is required when a `store` is given (index is not a stable identity)');
  if (persistent && o.id === undefined) throw new TypeError('`id` is required when a `store` is given');
  const id = o.id ?? randomUUID();
  const conc = typeof o.concurrency === 'number' ? { max: o.concurrency } : (o.concurrency ?? { max: 4 });
  const maxConc = int('concurrency.max', conc.max, 1);
  const minConc = int('concurrency.min', (conc as { min?: number }).min ?? 1, 1);
  if (o.rate) { int('rate.limit', o.rate.limit, 1); int('rate.intervalMs', o.rate.intervalMs, 1); }
  const retries = int('retries', o.retries ?? 3, 0);
  const rlRetries = int('rateLimitRetries', o.rateLimitRetries ?? 5, 0);
  const baseMs = int('backoff.baseMs', o.backoff?.baseMs ?? 500, 0, MAX_TIMER);
  const maxMs = int('backoff.maxMs', o.backoff?.maxMs ?? 30_000, 0, MAX_TIMER);
  const timeoutMs = o.timeoutMs === undefined ? undefined : int('timeoutMs', o.timeoutMs, 1, MAX_TIMER);
  const graceMs = int('graceMs', o.graceMs ?? 5000, 0, MAX_TIMER);
  const staleMs = int('lockStaleMs', o.lockStaleMs ?? 30_000, 100, MAX_TIMER);

  // Keys are validated up front so duplicates fail before any task has run.
  const keys = items.map((it, i) => {
    const k = o.key ? o.key(it, i) : String(i);
    if (typeof k !== 'string' || k === '') throw new TypeError(`key() must return a non-empty string (index ${i})`);
    return k;
  });
  const seen = new Map<string, number>();
  keys.forEach((k, i) => { const j = seen.get(k); if (j !== undefined) throw new DuplicateKeyError(k, j, i); seen.set(k, i); });
  const fps = items.map((it) => (o.fingerprint ? o.fingerprint(it) : null));

  const store = o.store ?? memoryStore();
  const lock = await store.lock(id, { staleMs }).catch((e) => { throw e instanceof ResumapError ? e : new StoreError('Cannot lock run', { cause: e }); });

  const stop = new AbortController();
  const hard = new AbortController();
  const sched = new Scheduler({ max: maxConc, min: minConc, rate: o.rate });
  let hb: NodeJS.Timeout | undefined;
  let graceTimer: NodeJS.Timeout | undefined;
  let fatal: unknown;
  let aborted = false;
  const emit = (e: ResumapEvent) => { try { o.onEvent?.(e); } catch { /* observer errors never affect the run */ } };
  const progress: Progress = { done: 0, failed: 0, skipped: 0, total: items.length };
  const report = () => { try { o.onProgress?.({ ...progress }); } catch { /* same */ } };

  const results: (R | undefined)[] = new Array(items.length).fill(undefined);
  const succeeded: Succeeded<T, R>[] = [];
  const skipped: Succeeded<T, R>[] = [];
  const failed: Failed<T>[] = [];
  const remaining: Remaining<T>[] = [];

  // Abort stops new starts and starts the grace timer; a store error also hard-aborts attempts since nothing can be saved.
  const die = (e: unknown, reason: 'abort' | 'store-error') => {
    if (reason === 'store-error') fatal ??= e instanceof ResumapError ? e : new StoreError('Store failure', { cause: e });
    if (stop.signal.aborted) { if (reason === 'store-error') hard.abort(); return; }
    if (reason === 'store-error') hard.abort(); else aborted = true;
    emit({ type: 'shutdown', reason });
    stop.abort();
    sched.close(reason === 'abort' ? new AbortError('Run aborted') : fatal);
    if (reason === 'abort') {
      if (graceMs === 0) hard.abort(); else graceTimer = setTimeout(() => hard.abort(), graceMs);
    }
  };
  const onAbort = () => die(undefined, 'abort');

  try {
    const entries = await store.load(id).catch((e) => { throw e instanceof ResumapError ? e : new StoreError('Cannot load checkpoint', { cause: e }); });
    const pending: number[] = [];
    items.forEach((item, i) => {
      const e = entries.get(keys[i]!);
      if (e && e.fingerprint === fps[i]) {
        try {
          const result = JSON.parse(e.result) as R;
          results[i] = result;
          skipped.push({ item, index: i, key: keys[i]!, result, attempts: 0 });
          return;
        } catch { /* unreadable entry: rerun the item */ }
      }
      pending.push(i);
    });
    progress.skipped = skipped.length;
    emit({ type: 'resumed', skipped: skipped.length, total: items.length });
    report();

    // Three heartbeats per stale window tolerates one missed beat before another process may reclaim.
    hb = setInterval(() => { lock.heartbeat().catch((e) => die(e, 'store-error')); }, Math.floor(staleMs / 3));
    if (o.signal?.aborted) onAbort(); else o.signal?.addEventListener('abort', onAbort, { once: true });

    const backoff = (n: number) => Math.random() * Math.min(maxMs, baseMs * 2 ** (n - 1));
    const sleep = (ms: number) => new Promise<void>((resolve) => {
      if (stop.signal.aborted) return resolve();
      const done = () => { clearTimeout(t); stop.signal.removeEventListener('abort', done); resolve(); };
      const t = setTimeout(done, ms);
      stop.signal.addEventListener('abort', done, { once: true });
    });

    // slot is freed only when the task itself settles, even after a timeout
    // so a timed-out task that ignores its signal still holds it.
    const attemptOnce = (slot: Slot, i: number, attempt: number) => new Promise<R>((resolve, reject) => {
      const ac = new AbortController();
      let timer: NodeJS.Timeout | undefined;
      let over = false;
      const finish = (f: () => void) => { if (over) return; over = true; clearTimeout(timer); hard.signal.removeEventListener('abort', onHard); f(); };
      const onHard = () => { ac.abort(); finish(() => reject(new AbortError('Attempt aborted'))); };
      if (hard.signal.aborted) { slot.release(); return reject(new AbortError('Attempt aborted')); }
      hard.signal.addEventListener('abort', onHard, { once: true });
      if (timeoutMs !== undefined) timer = setTimeout(() => { const e = new TimeoutError(timeoutMs); ac.abort(e); finish(() => reject(e)); }, timeoutMs);
      // Derived from run id + key (+ fingerprint) only, so it is identical across retries and restarts.
      const idem = createHash('sha256').update(`${id}\0${keys[i]}\0${fps[i] ?? ''}`).digest('hex');
      Promise.resolve()
        .then(() => fn(items[i] as T, { index: i, key: keys[i]!, attempt, signal: ac.signal, idempotencyKey: idem }))
        .then((v) => finish(() => resolve(v)), (e) => finish(() => reject(e)))
        .finally(() => slot.release());
    });

    const runItem = async (i: number): Promise<void> => {
      const key = keys[i]!;
      const item = items[i] as T;
      let attempts = 0, normal = 0, rl = 0;
      const unfinished = () => { remaining.push({ item, index: i, key }); };
      for (;;) {
        let slot: Slot;
        try { slot = await sched.acquire(); } catch { return unfinished(); }
        attempts++;
        try {
          const value = await attemptOnce(slot, i, attempts);
          sched.success();
          if (persistent) {
            const text = serialize(value, key); // throws SerializationError → item failure, not a store failure
            try { await store.save(id, key, { fingerprint: fps[i]!, result: text }); }
            catch (e) { die(e, 'store-error'); return unfinished(); }
          }
          results[i] = value;
          succeeded.push({ item, index: i, key, result: value, attempts });
          progress.done++; emit({ type: 'item-done', key, index: i, attempts }); report();
          return;
        } catch (error) {
          // Shutdown interruptions are not item failures: the item stays 'remaining' and reruns on resume.
          if (hard.signal.aborted || (error instanceof AbortError && stop.signal.aborted)) return unfinished();
          const giveUp = () => { failed.push({ item, index: i, key, error, attempts }); progress.failed++; emit({ type: 'item-failed', key, index: i, attempts, error }); report(); };
          if (error instanceof RateLimitError) {
            if (++rl > rlRetries) return giveUp();
            // The global pause does the waiting, so this item re-queues immediately.
            const ms = error.retryAfterMs ?? backoff(rl) + 1;
            const p = sched.penalize(ms);
            emit({ type: 'rate-pause', key, delayMs: ms, until: p.until, concurrency: p.concurrency });
            emit({ type: 'retry', key, index: i, attempt: attempts, delayMs: ms, error });
          } else {
            if (error instanceof SerializationError) return giveUp();
            if (++normal > retries || (o.shouldRetry && !o.shouldRetry(error, { attempt: attempts, key, index: i }))) return giveUp();
            const ms = backoff(normal);
            emit({ type: 'retry', key, index: i, attempt: attempts, delayMs: ms, error });
            await sleep(ms);
          }
          if (stop.signal.aborted) return unfinished();
        }
      }
    };

    await Promise.all(pending.map(runItem));
  } finally {
    clearInterval(hb);
    clearTimeout(graceTimer);
    o.signal?.removeEventListener('abort', onAbort);
    sched.close();
    stop.abort();
    await lock.release().catch((e) => { fatal ??= e; });
  }
  if (fatal) throw fatal;

  const byIndex = <X extends { index: number }>(a: X[]) => a.sort((x, y) => x.index - y.index);
  emit({ type: 'done', progress: { ...progress }, aborted });
  return {
    id, results, succeeded: byIndex(succeeded), failed: byIndex(failed), skipped: byIndex(skipped),
    remaining: byIndex(remaining), aborted, ok: failed.length === 0 && remaining.length === 0,
  };
}
