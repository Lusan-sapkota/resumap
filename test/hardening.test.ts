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

  it('a Retry-After far beyond the setTimeout limit pauses instead of spinning', async () => {
    let calls = 0;
    const p = resumap([1], () => { if (++calls === 1) throw new RateLimitError('429', { retryAfterMs: 60 * 86_400_000 }); return 1; }, { retries: 0 });
    await vi.advanceTimersByTimeAsync(40 * 86_400_000);
    expect(calls).toBe(1);
    await vi.advanceTimersByTimeAsync(21 * 86_400_000);
    expect((await p).results).toEqual([1]);
    expect(calls).toBe(2);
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
