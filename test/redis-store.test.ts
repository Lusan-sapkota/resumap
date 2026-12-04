import { execFileSync } from 'node:child_process';
import { afterAll, describe, expect, it } from 'vitest';
import { LockError, resumap } from '../src/index.js';
import { redisCliStore } from '../examples/redis-store.js';

const up = (() => { try { return execFileSync('redis-cli', ['ping']).toString().trim() === 'PONG'; } catch { return false; } })();
const prefix = `resumap-test-${process.pid}`;
afterAll(() => { if (up) { const ks = execFileSync('redis-cli', ['--raw', 'KEYS', `${prefix}:*`]).toString().split('\n').filter(Boolean); if (ks.length) execFileSync('redis-cli', ['DEL', ...ks]); } });

describe.skipIf(!up)('example Redis Store against a real Redis', () => {
  it('checkpoints, resumes and locks', async () => {
    const store = redisCliStore({ prefix });
    const o = { id: 'job', key: String, store, concurrency: 4 };
    let calls = 0;
    const r1 = await resumap([1, 2, 3, 4], (n) => { calls++; if (n === 3) throw new Error('x'); return { n }; }, { ...o, retries: 0 });
    expect(r1.failed).toHaveLength(1);
    const r2 = await resumap([1, 2, 3, 4], (n) => { calls++; return { n }; }, o);
    expect(calls).toBe(5);
    expect(r2.results).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }]);

    const slow = resumap([1], () => new Promise((r) => setTimeout(() => r(1), 300)), { ...o, id: 'locked' });
    await new Promise((r) => setTimeout(r, 100));
    await expect(resumap([1], () => 1, { ...o, id: 'locked' })).rejects.toBeInstanceOf(LockError);
    await slow;
  });
});
