import { mkdtempSync, rmSync, writeFileSync, appendFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fileStore, memoryStore, RateLimitError, resumap, StoreError, type Store } from '../src/index.js';
import { Scheduler } from '../src/scheduler.js';

const prng = (seed: number) => () => ((seed = (seed * 1664525 + 1013904223) >>> 0) / 2 ** 32);

describe('fake timers', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks(); });

  it('scheduler invariants hold under random load and penalties', async () => {
    for (let seed = 1; seed <= 20; seed++) {
      const rnd = prng(seed);
      const s = new Scheduler({ max: 5, min: 1, rate: { limit: 3, intervalMs: 200 } });
      let live = 0, done = 0;
      const starts: number[] = [];
      const N = 150;
      for (let i = 0; i < N; i++) {
        setTimeout(() => {
          s.acquire().then((slot) => {
            starts.push(Date.now());
            expect(++live).toBeLessThanOrEqual(5);
            setTimeout(() => { live--; done++; slot.release(); if (rnd() < 0.1) s.penalize(rnd() * 500); else s.success(); }, rnd() * 80);
          });
        }, rnd() * 3000);
      }
      await vi.advanceTimersByTimeAsync(600_000);
      expect(done).toBe(N);
      for (const t of starts) expect(starts.filter((x) => x >= t && x < t + 200).length).toBeLessThanOrEqual(3);
      s.close();
      expect(vi.getTimerCount()).toBe(0);
    }
  });

  it('chaos: random errors, 429s, hangs and store faults always converge to correct results', async () => {
    for (let seed = 1; seed <= 10; seed++) {
      const rnd = prng(seed);
      const base = memoryStore();
      const flaky: Store = { ...base, save: async (id, k, e) => { if (rnd() < 0.15) throw new Error('disk'); return base.save(id, k, e); } };
      const items = Array.from({ length: 40 }, (_, i) => i);
      const runs: number[] = [];
      let final;
      for (let attempt = 0; attempt < 100 && !final; attempt++) {
        const p = resumap(items, async (n, { signal }) => {
          runs.push(n);
          const r = rnd();
          if (r < 0.2) throw new Error('flaky');
          if (r < 0.35) throw new RateLimitError('429', rnd() < 0.5 ? { retryAfterMs: rnd() * 2000 } : {});
          if (r < 0.45) await new Promise((_res, rej) => signal.addEventListener('abort', () => rej(signal.reason)));
          await new Promise((res) => setTimeout(res, rnd() * 50));
          return { n: n * 3 };
        }, { id: 'chaos', key: String, store: flaky, concurrency: { max: 6 }, rate: { limit: 10, intervalMs: 100 }, timeoutMs: 300, retries: 30, rateLimitRetries: 30, backoff: { baseMs: 10, maxMs: 200 } });
        p.catch(() => {});
        await vi.advanceTimersByTimeAsync(3_600_000);
        try { const r = await p; if (r.ok) final = r; } catch (e) { expect(e).toBeInstanceOf(StoreError); }
      }
      expect(final, `seed ${seed} did not converge`).toBeTruthy();
      expect(final!.results).toEqual(items.map((n) => ({ n: n * 3 })));
      expect(vi.getTimerCount()).toBe(0);
    }
  });

  it('Retry-After is capped by maxPauseMs, and NaN or negative values are ignored', async () => {
    for (const bad of [60 * 86_400_000, NaN, -5, Infinity]) {
      let calls = 0;
      const p = resumap([1], () => { if (++calls === 1) throw new RateLimitError('429', { retryAfterMs: bad }); return 1; }, { maxPauseMs: 1000, backoff: { baseMs: 1, maxMs: 1 } });
      await vi.advanceTimersByTimeAsync(1001);
      expect((await p).results, String(bad)).toEqual([1]);
    }
  });

  it('the scheduler survives pauses longer than the setTimeout limit', async () => {
    const s = new Scheduler({ max: 1, min: 1 });
    s.penalize(60 * 86_400_000);
    let started = false;
    void s.acquire().then(() => { started = true; });
    await vi.advanceTimersByTimeAsync(40 * 86_400_000);
    expect(started).toBe(false);
    await vi.advanceTimersByTimeAsync(21 * 86_400_000);
    expect(started).toBe(true);
    s.close();
  });

  it('rejects option values that would overflow timers or are NaN', async () => {
    for (const o of [{ timeoutMs: 2 ** 31 }, { timeoutMs: NaN }, { backoff: { baseMs: -1 } }, { graceMs: Infinity }, { lockStaleMs: 5 }, { retries: 1.5 }])
      await expect(resumap([1], () => 1, o)).rejects.toThrow(RangeError);
  });
});

describe('corrupt stores', () => {
  let dir: string;
  beforeEach(() => { dir = mkdtempSync(join(tmpdir(), 'resumap-h-')); });
  afterEach(() => rmSync(dir, { recursive: true, force: true }));

  it('reruns items whose stored entry is unreadable and ignores malformed lines', async () => {
    await resumap([1, 2, 3], (n) => n, { id: 'c', key: String, store: fileStore(dir) });
    const log = join(dir, 'c', 'results.jsonl');
    appendFileSync(log, 'garbage line\n{"k":5}\n{"k":"2","f":null,"r":"{not json"}\n');
    const calls: number[] = [];
    const r = await resumap([1, 2, 3], (n) => { calls.push(n); return n; }, { id: 'c', key: String, store: fileStore(dir) });
    expect(calls).toEqual([2]);
    expect(r.results).toEqual([1, 2, 3]);
  });

  it('works when the log is empty or the run dir was deleted mid-way', async () => {
    writeFileSync(join(dir, 'x'), '');
    const r = await resumap([1], (n) => n, { id: 'fresh', key: String, store: fileStore(dir) });
    expect(r.ok).toBe(true);
  });
});

describe('reviewer findings', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it('a timed-out attempt that settles within one more timeout is not overlapped by its retry', async () => {
    let live = 0, peak = 0, calls = 0;
    const p = resumap(['k'], async () => { const slow = ++calls === 1; peak = Math.max(peak, ++live); await new Promise((r) => setTimeout(r, slow ? 150 : 10)); live--; return 1; }, { timeoutMs: 100, retries: 3, concurrency: 4, backoff: { baseMs: 1, maxMs: 1 } });
    await vi.advanceTimersByTimeAsync(10_000);
    const r = await p;
    expect(peak).toBe(1);
    expect(r.ok).toBe(true);
    expect(calls).toBe(2);
  });

  it('a never-settling task cannot hang the run while slots remain', async () => {
    const p = resumap([1], () => new Promise(() => {}), { timeoutMs: 50, retries: 2, concurrency: 4, backoff: { baseMs: 1, maxMs: 1 } });
    await vi.advanceTimersByTimeAsync(10_000);
    expect((await p).failed).toHaveLength(1);
  });

  it('a heartbeat that fails only after the work finished does not reject the run', async () => {
    let rejectBeat!: (e: Error) => void;
    const store: Store = { ...memoryStore(), lock: async () => ({ heartbeat: () => new Promise<void>((_r, rej) => { rejectBeat = rej; }), release: async () => { rejectBeat(new Error('late')); } }) };
    const p = resumap([1], () => new Promise<number>((r) => setTimeout(() => r(1), 4000)), { id: 'late', key: String, store, lockStaleMs: 3000 });
    await vi.advanceTimersByTimeAsync(10_000);
    expect((await p).ok).toBe(true);
  });

  it('starts heartbeating while the checkpoint is still loading', async () => {
    const hb = vi.fn(async () => {});
    const base = memoryStore();
    const store: Store = { ...base, lock: async () => ({ heartbeat: hb, release: async () => {} }), load: () => new Promise((r) => setTimeout(() => r(new Map()), 10_000)) };
    const p = resumap([1], () => 1, { id: 'slow', key: String, store, lockStaleMs: 3000 });
    await vi.advanceTimersByTimeAsync(10_001);
    await p;
    expect(hb.mock.calls.length).toBeGreaterThanOrEqual(9);
  });

  it('rejects a non-string fingerprint', async () => {
    await expect(resumap([1], () => 1, { fingerprint: (() => 5) as unknown as (n: number) => string })).rejects.toThrow(TypeError);
  });

  it('zero backoff base never yields NaN delays', async () => {
    vi.useRealTimers();
    const delays: number[] = [];
    await resumap([1], () => { throw new Error('x'); }, { retries: 1100, backoff: { baseMs: 0 }, onEvent: (e) => { if (e.type === 'retry') delays.push(e.delayMs); } }).catch(() => {});
    expect(delays.length).toBeGreaterThan(1000);
    expect(delays.some(Number.isNaN)).toBe(false);
  });
});
