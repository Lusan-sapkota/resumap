import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Scheduler } from '../src/scheduler.js';

beforeEach(() => vi.useFakeTimers());
afterEach(() => vi.useRealTimers());

const startTimes = async (s: Scheduler, n: number, hold = 0) => {
  const t0 = Date.now();
  const times: number[] = [];
  for (let i = 0; i < n; i++) s.acquire().then((slot) => { times.push(Date.now() - t0); setTimeout(() => slot.release(), hold); });
  return times;
};

describe('Scheduler', () => {
  it('caps tasks in flight', async () => {
    const s = new Scheduler({ max: 2, min: 1 });
    let live = 0, peak = 0;
    for (let i = 0; i < 6; i++) s.acquire().then((slot) => { peak = Math.max(peak, ++live); setTimeout(() => { live--; slot.release(); }, 100); });
    await vi.advanceTimersByTimeAsync(1000);
    expect(peak).toBe(2);
    s.close();
  });

  it('caps starts in a sliding window', async () => {
    const s = new Scheduler({ max: 10, min: 1, rate: { limit: 2, intervalMs: 1000 } });
    const times = await startTimes(s, 5);
    await vi.advanceTimersByTimeAsync(5000);
    expect(times).toEqual([0, 0, 1000, 1000, 2000]);
    s.close();
  });

  it('penalize pauses starts, halves concurrency once per window, then recovers gradually', async () => {
    const s = new Scheduler({ max: 8, min: 1 });
    expect(s.penalize(1000).concurrency).toBe(4);
    expect(s.penalize(500).concurrency).toBe(4); // same window: no second halving
    const times = await startTimes(s, 1);
    await vi.advanceTimersByTimeAsync(999);
    expect(times).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    expect(times).toEqual([1000]);
    for (let i = 0; i < 4; i++) s.success();
    expect(s.concurrency).toBe(5);
    for (let i = 0; i < 100; i++) s.success();
    expect(s.concurrency).toBe(8);
    s.close();
  });

  it('never drops below min', () => {
    const s = new Scheduler({ max: 4, min: 2 });
    s.penalize(0); vi.setSystemTime(Date.now() + 1); s.penalize(0); vi.setSystemTime(Date.now() + 1); s.penalize(0);
    expect(s.concurrency).toBe(2);
    s.close();
  });

  it('close rejects waiters and leaves no timers', async () => {
    const s = new Scheduler({ max: 1, min: 1, rate: { limit: 1, intervalMs: 1000 } });
    await s.acquire();
    const p = s.acquire();
    const caught = p.catch((e) => e);
    s.close(new Error('x'));
    expect((await caught).message).toBe('x');
    await expect(s.acquire()).rejects.toThrow('x');
    expect(vi.getTimerCount()).toBe(0);
  });
});
