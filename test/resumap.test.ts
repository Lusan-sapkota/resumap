import { getEventListeners } from 'node:events';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  AbortError, DuplicateKeyError, LockError, RateLimitError, SerializationError, StoreError, TimeoutError,
  memoryStore, parseRetryAfter, resumap, type ResumapEvent, type Store,
} from '../src/index.js';

beforeEach(() => { vi.useFakeTimers(); vi.spyOn(Math, 'random').mockReturnValue(1); });
afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks(); });

const run = async <V>(p: Promise<V>, ms = 600_000) => { const r = p.then((v) => v, (e) => { throw e; }); r.catch(() => {}); await vi.advanceTimersByTimeAsync(ms); return r; };
const nums = [1, 2, 3, 4, 5];
const common = { backoff: { baseMs: 100, maxMs: 10_000 } };

describe('basics', () => {
  it('returns results in input order and infers types', async () => {
    const r = await run(resumap(nums, async (n, { index }) => { await new Promise((res) => setTimeout(res, (5 - n) * 10)); return `${n}:${index}`; }, { concurrency: 5 }));
    expect(r.results).toEqual(['1:0', '2:1', '3:2', '4:3', '5:4']);
    expect(r.ok).toBe(true);
    expect(r.succeeded.map((s) => s.index)).toEqual([0, 1, 2, 3, 4]);
  });

  it('one failure never discards the others', async () => {
    const r = await run(resumap(nums, (n) => { if (n === 3) throw new Error('boom'); return n; }, { ...common, retries: 1 }));
    expect(r.results).toEqual([1, 2, undefined, 4, 5]);
    expect(r.failed).toHaveLength(1);
    expect(r.failed[0]).toMatchObject({ item: 3, attempts: 2 });
    expect((r.failed[0]!.error as Error).message).toBe('boom');
    expect(r.ok).toBe(false);
  });

  it('rejects duplicate keys before any task starts', async () => {
    const fn = vi.fn();
    await expect(resumap([{ id: 'a' }, { id: 'b' }, { id: 'a' }], fn, { key: (x) => x.id })).rejects.toBeInstanceOf(DuplicateKeyError);
    expect(fn).not.toHaveBeenCalled();
  });

  it('requires key and id with a store', async () => {
    await expect(resumap([1], () => 1, { store: memoryStore(), id: 'x' })).rejects.toThrow(/key/);
    await expect(resumap([1], () => 1, { store: memoryStore(), key: String })).rejects.toThrow(/id/);
  });

  it('validates options', async () => {
    await expect(resumap([1], () => 1, { concurrency: 0 })).rejects.toThrow(RangeError);
  });

  it('empty input', async () => {
    const r = await resumap([], () => 1);
    expect(r.results).toEqual([]);
    expect(r.ok).toBe(true);
  });
});

describe('concurrency and rate', () => {
  it('respects the concurrency cap', async () => {
    let live = 0, peak = 0;
    await run(resumap(Array.from({ length: 20 }, (_, i) => i), async () => { peak = Math.max(peak, ++live); await new Promise((r) => setTimeout(r, 50)); live--; }, { concurrency: { max: 3 } }));
    expect(peak).toBe(3);
  });

  it('retries count against the rate limit', async () => {
    const starts: number[] = [];
    const t0 = Date.now();
    let first = true;
    await run(resumap([1, 2, 3], (n) => { starts.push(Date.now() - t0); if (n === 1 && first) { first = false; throw new Error('x'); } return n; },
      { rate: { limit: 2, intervalMs: 1000 }, concurrency: 5, backoff: { baseMs: 1 }, retries: 1 }));
    expect(starts).toHaveLength(4);
    for (const s of starts) expect(starts.filter((x) => x >= s && x < s + 1000).length).toBeLessThanOrEqual(2);
  });
});

describe('retries', () => {
  it('uses exponential backoff with jitter ceiling', async () => {
    const delays: number[] = [];
    await run(resumap([1], () => { throw new Error('x'); }, { retries: 3, backoff: { baseMs: 100, maxMs: 250 }, onEvent: (e) => { if (e.type === 'retry') delays.push(e.delayMs); } }));
    expect(delays).toEqual([100, 200, 250]); // random=1 → ceiling, capped by maxMs
  });

  it('honours shouldRetry', async () => {
    const fn = vi.fn(() => { throw new Error('fatal'); });
    const r = await run(resumap([1], fn, { retries: 5, shouldRetry: (e) => (e as Error).message !== 'fatal' }));
    expect(fn).toHaveBeenCalledTimes(1);
    expect(r.failed[0]!.attempts).toBe(1);
  });

  it('rate-limit retries do not burn normal retries, and have their own allowance', async () => {
    let calls = 0;
    const r = await run(resumap([1], () => { calls++; if (calls <= 3) throw new RateLimitError('429', { retryAfterMs: 10 }); if (calls === 4) throw new Error('flaky'); return 'ok'; }, { ...common, retries: 1, rateLimitRetries: 3 }));
    expect(r.results).toEqual(['ok']);
    expect(calls).toBe(5);

    calls = 0;
    const r2 = await run(resumap([1], () => { calls++; throw new RateLimitError('429', { retryAfterMs: 10 }); }, { ...common, retries: 9, rateLimitRetries: 2 }));
    expect(calls).toBe(3);
    expect(r2.failed[0]!.error).toBeInstanceOf(RateLimitError);
  });
});

describe('adaptive backoff', () => {
  it('a 429 pauses all new starts for Retry-After and lowers concurrency', async () => {
    const t0 = Date.now();
    const starts: Array<[number, number]> = [];
    const events: ResumapEvent[] = [];
    let limited = false;
    await run(resumap(Array.from({ length: 6 }, (_, i) => i), async (n, ctx) => {
      starts.push([n, Date.now() - t0]);
      if (n === 0 && !limited) { limited = true; throw new RateLimitError('429', { retryAfterMs: 5000 }); }
      await new Promise((r) => setTimeout(r, 100));
    }, { concurrency: 4, ...common, onEvent: (e) => events.push(e) }));
    const pause = events.find((e) => e.type === 'rate-pause');
    expect(pause).toMatchObject({ delayMs: 5000, concurrency: 2 });
    const afterFirst = starts.filter(([, t]) => t > 0);
    expect(afterFirst.length).toBeGreaterThan(0);
    expect(Math.min(...afterFirst.map(([, t]) => t))).toBe(5000);
  });

  it('parses Retry-After as seconds and HTTP dates', () => {
    expect(parseRetryAfter('3')).toBe(3000);
    expect(parseRetryAfter('1.5')).toBe(1500);
    const now = Date.parse('2026-12-04T10:00:00Z');
    expect(parseRetryAfter('Fri, 04 Dec 2026 10:00:30 GMT', now)).toBe(30_000);
    expect(parseRetryAfter('Fri, 04 Dec 2026 09:00:00 GMT', now)).toBe(0);
    expect(parseRetryAfter('garbage')).toBeUndefined();
    expect(parseRetryAfter(null)).toBeUndefined();
    expect(RateLimitError.from({ status: 429, headers: { get: () => '7' } }).retryAfterMs).toBe(7000);
  });
});

describe('timeouts', () => {
  it('times out an attempt, aborts its signal, and retries', async () => {
    let calls = 0;
    const signals: AbortSignal[] = [];
    const r = await run(resumap([1], async (_n, { signal }) => {
      signals.push(signal);
      if (++calls === 1) await new Promise((_res, rej) => signal.addEventListener('abort', () => rej(signal.reason)));
      return 'ok';
    }, { timeoutMs: 1000, ...common }));
    expect(r.results).toEqual(['ok']);
    expect(signals[0]!.aborted).toBe(true);
    expect(signals[0]!.reason).toBeInstanceOf(TimeoutError);
  });

  it('reports TimeoutError when retries are exhausted', async () => {
    const r = await run(resumap([1], () => new Promise(() => {}), { timeoutMs: 100, retries: 1, ...common }));
    expect(r.failed[0]!.error).toBeInstanceOf(TimeoutError);
  });

  it('a timed-out task that ignores its signal keeps its slot until it settles', async () => {
    const t0 = Date.now();
    const starts: number[] = [];
    await run(resumap([1, 2], async (n) => { starts.push(Date.now() - t0); if (n === 1) await new Promise((r) => setTimeout(r, 5000)); }, { concurrency: 1, timeoutMs: 100, retries: 0 }));
    expect(starts).toEqual([0, 5000]); // item 2 waited for the zombie, not for the 100ms timeout
  });
});

describe('abort and graceful shutdown', () => {
  it('stops new starts, lets running tasks finish within grace, reports what remains', async () => {
    const ac = new AbortController();
    const started: number[] = [];
    const p = resumap([1, 2, 3, 4], async (n) => { started.push(n); await new Promise((r) => setTimeout(r, 1000)); return n; },
      { concurrency: 2, signal: ac.signal, graceMs: 5000, store: memoryStore(), id: 'g', key: String });
    await vi.advanceTimersByTimeAsync(10);
    ac.abort();
    const r = await run(p);
    expect(started).toEqual([1, 2]);
    expect(r.aborted).toBe(true);
    expect(r.results).toEqual([1, 2, undefined, undefined]);
    expect(r.remaining.map((x) => x.item)).toEqual([3, 4]);
  });

  it('hard-aborts running attempts after the grace period', async () => {
    const ac = new AbortController();
    let sig!: AbortSignal;
    const p = resumap([1], (_n, { signal }) => { sig = signal; return new Promise(() => {}); }, { signal: ac.signal, graceMs: 2000 });
    await vi.advanceTimersByTimeAsync(10);
    ac.abort();
    await vi.advanceTimersByTimeAsync(1999);
    expect(sig.aborted).toBe(false);
    const r = await run(p);
    expect(sig.aborted).toBe(true);
    expect(r.remaining).toHaveLength(1);
  });

  it('an already-aborted signal starts nothing', async () => {
    const fn = vi.fn();
    const r = await resumap([1, 2], fn, { signal: AbortSignal.abort() });
    expect(fn).not.toHaveBeenCalled();
    expect(r.remaining).toHaveLength(2);
  });

  it('abort during retry backoff leaves the item remaining', async () => {
    const ac = new AbortController();
    const p = resumap([1], () => { throw new Error('x'); }, { signal: ac.signal, backoff: { baseMs: 60_000 } });
    await vi.advanceTimersByTimeAsync(10);
    ac.abort();
    const r = await run(p);
    expect(r.remaining).toHaveLength(1);
    expect(r.failed).toHaveLength(0);
  });

  it('exports AbortError', () => { expect(new AbortError().code).toBe('ABORTED'); });
});

describe('no leaks', () => {
  it('leaves no timers or abort listeners after success, failure and abort', async () => {
    const ac = new AbortController();
    await run(resumap([1, 2, 3], (n) => { if (n === 2) throw new Error('x'); return n; }, { signal: ac.signal, timeoutMs: 1000, retries: 1, ...common, rate: { limit: 1, intervalMs: 100 } }));
    expect(vi.getTimerCount()).toBe(0);
    expect(getEventListeners(ac.signal, 'abort')).toHaveLength(0);

    const ac2 = new AbortController();
    const p = resumap([1, 2, 3], () => new Promise(() => {}), { signal: ac2.signal, graceMs: 100, timeoutMs: 60_000, concurrency: 1 });
    await vi.advanceTimersByTimeAsync(10);
    ac2.abort();
    await run(p);
    expect(vi.getTimerCount()).toBe(0);
    expect(getEventListeners(ac2.signal, 'abort')).toHaveLength(0);
  });
});

describe('checkpoint and resume', () => {
  it('skips completed items on rerun with the same id and retries failed ones', async () => {
    const store = memoryStore();
    const calls: number[] = [];
    let flaky = true;
    const fn = (n: number) => { calls.push(n); if (n === 2 && flaky) throw new Error('x'); return n * 10; };
    const o = { id: 'r1', key: String, store, retries: 0 };
    const a = await run(resumap([1, 2, 3], fn, o));
    expect(a.failed.map((f) => f.item)).toEqual([2]);
    calls.length = 0; flaky = false;
    const b = await run(resumap([1, 2, 3], fn, o));
    expect(calls).toEqual([2]);
    expect(b.results).toEqual([10, 20, 30]);
    expect(b.skipped.map((s) => s.item)).toEqual([1, 3]);
    expect(b.succeeded.map((s) => s.item)).toEqual([2]);
  });

  it('same key but changed data: reused by default, rerun when a fingerprint differs', async () => {
    const store = memoryStore();
    const fn = vi.fn((x: { id: string; v: number }) => x.v);
    await run(resumap([{ id: 'a', v: 1 }], fn, { id: 'c', key: (x) => x.id, store }));
    const same = await run(resumap([{ id: 'a', v: 2 }], fn, { id: 'c', key: (x) => x.id, store }));
    expect(same.results).toEqual([1]); // stale by design without fingerprint
    const fp = await run(resumap([{ id: 'a', v: 2 }], fn, { id: 'c', key: (x) => x.id, store, fingerprint: (x) => String(x.v) }));
    expect(fp.results).toEqual([2]);
    const again = await run(resumap([{ id: 'a', v: 2 }], fn, { id: 'c', key: (x) => x.id, store, fingerprint: (x) => String(x.v) }));
    expect(again.skipped).toHaveLength(1);
  });

  it('idempotencyKey is stable across retries and reruns, and distinct per item', async () => {
    const keys: string[] = [];
    const store = memoryStore();
    let n = 0;
    const fn = (x: number, c: { idempotencyKey: string }) => { keys.push(c.idempotencyKey); if (x === 1 && ++n === 1) throw new Error('x'); return x; };
    await run(resumap([1, 2], fn, { id: 'i', key: String, store, ...common }));
    expect(keys[0]).toBe(keys[2]);
    expect(keys[0]).not.toBe(keys[1]);
    const other = await run(resumap([1], (_x, c) => c.idempotencyKey, { id: 'other', key: String, store: memoryStore() }));
    expect(other.results[0]).not.toBe(keys[0]);
  });

  it('rejects non-serializable results clearly when a store is used', async () => {
    const r = await run(resumap([1], () => ({ when: new Date() }), { id: 's', key: String, store: memoryStore(), retries: 3 }));
    expect(r.failed[0]!.error).toBeInstanceOf(SerializationError);
    expect(r.failed[0]!.attempts).toBe(1);
    expect((r.failed[0]!.error as Error).message).toMatch(/\$\.when.*Date/);
    for (const bad of [undefined, () => 1, 1n, NaN, new Map(), Symbol('x')]) {
      const x = await run(resumap([1], () => bad, { id: 's2', key: String, store: memoryStore(), retries: 0 }));
      expect(x.failed[0]!.error).toBeInstanceOf(SerializationError);
    }
    const cyc: Record<string, unknown> = {}; cyc.self = cyc;
    const c = await run(resumap([1], () => cyc, { id: 's3', key: String, store: memoryStore(), retries: 0 }));
    expect((c.failed[0]!.error as Error).message).toMatch(/circular/);
  });

  it('allows any value without a store', async () => {
    const d = new Date();
    expect((await run(resumap([1], () => d))).results).toEqual([d]);
  });

  it('refuses a second concurrent run of the same id', async () => {
    const store = memoryStore();
    const first = resumap([1], () => new Promise((r) => setTimeout(() => r(1), 1000)), { id: 'dup', key: String, store });
    await vi.advanceTimersByTimeAsync(10);
    await expect(resumap([1], () => 1, { id: 'dup', key: String, store })).rejects.toBeInstanceOf(LockError);
    await run(first);
    await expect(run(resumap([1], () => 1, { id: 'dup', key: String, store }))).resolves.toBeTruthy();
  });
});

describe('store failure', () => {
  const failingStore = (over: Partial<Store>): Store => ({ ...memoryStore(), ...over });

  it('stops starting tasks and surfaces the error when save fails', async () => {
    const fn = vi.fn(async (n: number) => n);
    const store = failingStore({ save: async () => { throw new Error('disk full'); } });
    const err = await run(resumap([1, 2, 3, 4], fn, { id: 'f', key: String, store, concurrency: 1 })).catch((e) => e);
    expect(err).toBeInstanceOf(StoreError);
    expect((err.cause as Error).message).toBe('disk full');
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('surfaces load failures and releases the lock', async () => {
    const release = vi.fn(async () => {});
    const store = failingStore({ lock: async () => ({ heartbeat: async () => {}, release }), load: async () => { throw new Error('nope'); } });
    await expect(resumap([1], () => 1, { id: 'l', key: String, store })).rejects.toBeInstanceOf(StoreError);
    expect(release).toHaveBeenCalled();
  });

  it('a failed heartbeat (lost lock) stops the run', async () => {
    const store = failingStore({ lock: async () => ({ heartbeat: async () => { throw new LockError('lost'); }, release: async () => {} }) });
    const fn = vi.fn(() => new Promise((r) => setTimeout(() => r(1), 100_000)));
    const err = await run(resumap([1, 2, 3], fn, { id: 'h', key: String, store, concurrency: 1, lockStaleMs: 3000 }), 10_000).catch((e) => e);
    expect(err).toBeInstanceOf(LockError);
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('heartbeats while running', async () => {
    const hb = vi.fn(async () => {});
    const store = failingStore({ lock: async () => ({ heartbeat: hb, release: async () => {} }) });
    await run(resumap([1], () => new Promise((r) => setTimeout(() => r(1), 10_000)), { id: 'hb', key: String, store, lockStaleMs: 3000 }));
    expect(hb.mock.calls.length).toBeGreaterThanOrEqual(9);
  });
});

describe('observability', () => {
  it('emits progress and events', async () => {
    const progress: unknown[] = [];
    const types: string[] = [];
    await run(resumap([1, 2], (n) => { if (n === 1) throw new Error('x'); return n; }, { retries: 0, onProgress: (p) => progress.push(p), onEvent: (e) => types.push(e.type) }));
    expect(progress.at(-1)).toEqual({ done: 1, failed: 1, skipped: 0, total: 2 });
    expect(types).toContain('item-failed');
    expect(types.at(-1)).toBe('done');
  });

  it('observer exceptions do not break the run', async () => {
    const r = await run(resumap([1], () => 1, { onProgress: () => { throw new Error('ui'); }, onEvent: () => { throw new Error('ui'); } }));
    expect(r.ok).toBe(true);
  });
});
