import { createHash, randomUUID } from 'node:crypto';
import { AbortError, DuplicateKeyError, LockError, RateLimitError, ResumapError, SerializationError, StoreError, TimeoutError } from './errors.js';
import { memoryStore } from './memory-store.js';
import { Scheduler, type Slot } from './scheduler.js';
import { serialize } from './serialize.js';
import type { Failed, Progress, Remaining, ResumapEvent, ResumapOptions, RunResult, Succeeded, TaskFn } from './types.js';

const MAX_TIMER = 2 ** 31 - 1;
const wrapStore = (msg: string, e: unknown) => (e instanceof ResumapError ? e : new StoreError(msg, { cause: e }));
const int = (name: string, v: number, min: number, max = Infinity): number => {
  if (!Number.isInteger(v) || v < min || v > max) throw new RangeError(`${name} must be an integer in [${min}, ${max}], got ${v}`);
  return v;
};

export async function resumap<T, R>(input: readonly T[], fn: TaskFn<T, R>, options: ResumapOptions<T> = {}): Promise<RunResult<T, R>> {
  const o = options;
  const items = Array.from(input); // dense snapshot: holes become undefined items, later mutation is ignored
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
  const maxPauseMs = int('maxPauseMs', o.maxPauseMs ?? 600_000, 0, MAX_TIMER);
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
  const fps = items.map((it, i) => {
    const f = o.fingerprint ? o.fingerprint(it) : null;
    if (f !== null && typeof f !== 'string') throw new TypeError(`fingerprint() must return a string (index ${i})`);
    return f;
  });

  const store = o.store ?? memoryStore();
  const lock = await store.lock(id, { staleMs }).catch((e) => { throw e instanceof ResumapError ? e : new StoreError('Cannot lock run', { cause: e }); });

  const stop = new AbortController();
  const hard = new AbortController();
  const sched = new Scheduler({ max: maxConc, min: minConc, rate: o.rate });
  let hb: NodeJS.Timeout | undefined;
  let graceTimer: NodeJS.Timeout | undefined;
  let fatal: unknown;
  let aborted = false;
  const quiet = (f: (() => unknown) | undefined) => { try { void Promise.resolve(f?.()).catch(() => {}); } catch { /* observer errors never affect the run */ } };
  const emit = (e: ResumapEvent) => quiet(() => o.onEvent?.(e));
  const progress: Progress = { done: 0, failed: 0, skipped: 0, total: items.length };
  const report = () => quiet(() => o.onProgress?.({ ...progress }));

  const results: (R | undefined)[] = new Array(items.length).fill(undefined);
  const succeeded: Succeeded<T, R>[] = [];
  const skipped: Succeeded<T, R>[] = [];
  const failed: Failed<T>[] = [];
  const remaining: Remaining<T>[] = [];

  // Abort stops new starts and starts the grace timer; a store error also hard-aborts attempts since nothing can be saved.
  const die = (e: unknown, reason: 'abort' | 'error') => {
    if (reason === 'error') fatal ??= e;
    if (stop.signal.aborted) { if (reason === 'error') hard.abort(new AbortError('Run failed')); return; }
    if (reason === 'error') hard.abort(new AbortError('Run failed')); else aborted = true;
    emit({ type: 'shutdown', reason });
    stop.abort();
    sched.close(reason === 'abort' ? new AbortError('Run aborted') : fatal);
    if (reason === 'abort') {
      if (graceMs === 0) hard.abort(new AbortError('Run aborted')); else graceTimer = setTimeout(() => hard.abort(new AbortError('Run aborted')), graceMs);
    }
  };
  const onAbort = () => die(undefined, 'abort');
  let working = true;
  // Started before load so a slow load cannot let the lock go stale; three beats per window tolerate one missed beat.
  hb = setInterval(() => { lock.heartbeat().catch((e) => { if (working) die(wrapStore('Lock heartbeat failed', e), 'error'); }); }, Math.floor(staleMs / 3));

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

    if (o.signal?.aborted) onAbort(); else o.signal?.addEventListener('abort', onAbort, { once: true });

    const backoff = (n: number) => Math.random() * Math.min(maxMs, baseMs * 2 ** Math.min(n - 1, 30));
    const sleep = (ms: number) => new Promise<void>((resolve) => {
      if (stop.signal.aborted) return resolve();
      const done = () => { clearTimeout(t); stop.signal.removeEventListener('abort', done); resolve(); };
      const t = setTimeout(done, ms);
      stop.signal.addEventListener('abort', done, { once: true });
    });

    // Slot is freed only when the task itself settles, so a timed-out task that ignores its signal still holds it.
    const attemptOnce = (slot: Slot, i: number, attempt: number, track: (settled: Promise<unknown>) => void) => new Promise<R>((resolve, reject) => {
      const ac = new AbortController();
      let timer: NodeJS.Timeout | undefined;
      let over = false;
      const finish = (f: () => void) => { if (over) return; over = true; clearTimeout(timer); hard.signal.removeEventListener('abort', onHard); f(); };
      const onHard = () => { ac.abort(hard.signal.reason); finish(() => reject(new AbortError('Attempt aborted'))); };
      if (hard.signal.aborted) { slot.release(); return reject(new AbortError('Attempt aborted')); }
      hard.signal.addEventListener('abort', onHard, { once: true });
      if (timeoutMs !== undefined) timer = setTimeout(() => { const e = new TimeoutError(timeoutMs); ac.abort(e); finish(() => reject(e)); }, timeoutMs);
      // Derived from run id + key (+ fingerprint) only, so it is identical across retries and restarts.
      const idem = createHash('sha256').update(`${id}\0${keys[i]}\0${fps[i] ?? ''}`).digest('hex');
      track(Promise.resolve()
        .then(() => fn(items[i] as T, { index: i, key: keys[i]!, attempt, signal: ac.signal, idempotencyKey: idem }))
        .then((v) => finish(() => resolve(v)), (e) => finish(() => reject(e)))
        .finally(() => slot.release()));
    });

    const untilSettledOrStopped = (p: Promise<unknown>, maxWaitMs: number) => new Promise<void>((resolve) => {
      const t = setTimeout(() => done(), maxWaitMs);
      const done = () => { clearTimeout(t); stop.signal.removeEventListener('abort', done); resolve(); };
      if (stop.signal.aborted) return done();
      stop.signal.addEventListener('abort', done, { once: true });
      void p.then(done);
    });

    const runItem = async (i: number): Promise<void> => {
      const key = keys[i]!;
      const item = items[i] as T;
      let attempts = 0, normal = 0, rl = 0;
      const unfinished = () => { remaining.push({ item, index: i, key }); };
      let lastSettled: Promise<unknown> | undefined;
      let zombie: Promise<unknown> | undefined;
      for (;;) {
        // Avoid running a key twice at once: give a timed-out attempt one more timeout to settle, then retry anyway.
        if (zombie) { await untilSettledOrStopped(zombie, timeoutMs ?? 0); zombie = undefined; }
        let slot: Slot;
        try { slot = await sched.acquire(); } catch { return unfinished(); }
        attempts++;
        try {
          const value = await attemptOnce(slot, i, attempts, (p) => { lastSettled = p; });
          sched.success();
          if (persistent) {
            const text = serialize(value, key); // throws SerializationError → item failure, not a store failure
            try { await store.save(id, key, { fingerprint: fps[i]!, result: text }); }
            catch (e) { die(wrapStore('Cannot save checkpoint', e), 'error'); return unfinished(); }
          }
          results[i] = value;
          succeeded.push({ item, index: i, key, result: value, attempts });
          progress.done++; emit({ type: 'item-done', key, index: i, attempts }); report();
          return;
        } catch (error) {
          // Shutdown interruptions are not item failures: the item stays 'remaining' and reruns on resume.
          if (hard.signal.aborted || (error instanceof AbortError && stop.signal.aborted)) return unfinished();
          if (error instanceof TimeoutError) zombie = lastSettled;
          const giveUp = () => { failed.push({ item, index: i, key, error, attempts }); progress.failed++; emit({ type: 'item-failed', key, index: i, attempts, error }); report(); };
          if (error instanceof RateLimitError) {
            if (++rl > rlRetries) return giveUp();
            // The global pause does the waiting, so this item re-queues immediately.
            const asked = error.retryAfterMs !== undefined && error.retryAfterMs >= 0 ? error.retryAfterMs : undefined; // NaN or negative: ignore
            const ms = Math.min(asked ?? backoff(rl) + 1, maxPauseMs);
            const p = sched.penalize(ms);
            emit({ type: 'rate-pause', key, delayMs: ms, until: p.until, concurrency: p.concurrency });
            emit({ type: 'retry', key, index: i, attempt: attempts, delayMs: ms, error });
          } else {
            if (error instanceof SerializationError) return giveUp();
            let retry = ++normal <= retries;
            if (retry && o.shouldRetry) { try { retry = o.shouldRetry(error, { attempt: attempts, key, index: i }); } catch { retry = false; } } // a throwing predicate means do not retry
            if (!retry) return giveUp();
            const ms = backoff(normal);
            emit({ type: 'retry', key, index: i, attempt: attempts, delayMs: ms, error });
            await sleep(ms);
          }
          if (stop.signal.aborted) return unfinished();
        }
      }
    };

    // Any unexpected throw stops the run instead of leaving tasks running past lock release.
    await Promise.all(pending.map((i) => runItem(i).catch((e) => die(e, 'error'))));
    working = false;
  } finally {
    working = false;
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
