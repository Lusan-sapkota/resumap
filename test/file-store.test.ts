import { appendFileSync, mkdtempSync, readFileSync, rmSync, utimesSync, writeFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { fileStore, LockError, resumap, StoreError } from '../src/index.js';

let dir: string;
beforeEach(() => { dir = mkdtempSync(join(tmpdir(), 'resumap-')); });
afterEach(() => rmSync(dir, { recursive: true, force: true }));
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('fileStore', () => {
  it('persists results and resumes across store instances', async () => {
    const o = { id: 'a', key: String, concurrency: 3 };
    let calls = 0;
    const r1 = await resumap([1, 2, 3], (n) => { calls++; return { n }; }, { ...o, store: fileStore(dir) });
    expect(r1.ok).toBe(true);
    const r2 = await resumap([1, 2, 3], (n) => { calls++; return { n }; }, { ...o, store: fileStore(dir) });
    expect(calls).toBe(3);
    expect(r2.results).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
    expect(r2.skipped).toHaveLength(3);
  });

  it('survives a torn final line (crash mid-write) and keeps appending cleanly', async () => {
    await resumap([1, 2], (n) => n, { id: 't', key: String, store: fileStore(dir) });
    const log = join(dir, 't', 'results.jsonl');
    appendFileSync(log, '{"k":"3","f":null,"r":"3'); // torn write, no newline
    const calls: number[] = [];
    const r = await resumap([1, 2, 3, 4], (n) => { calls.push(n); return n; }, { id: 't', key: String, store: fileStore(dir) });
    expect(calls.sort()).toEqual([3, 4]);
    expect(r.results).toEqual([1, 2, 3, 4]);
    for (const l of readFileSync(log, 'utf8').trimEnd().split('\n')) expect(() => JSON.parse(l)).not.toThrow();
    const again = await resumap([1, 2, 3, 4], () => { throw new Error('should not run'); }, { id: 't', key: String, store: fileStore(dir) });
    expect(again.skipped).toHaveLength(4);
  });

  it('keys with odd characters round-trip', async () => {
    const keys = ['a/b', 'new\nline', '"quoted"', '../x', 'ünïcode✓'];
    await resumap(keys, (k) => k.length, { id: 'k', key: (k) => k, store: fileStore(dir) });
    const r = await resumap(keys, () => -1, { id: 'k', key: (k) => k, store: fileStore(dir) });
    expect(r.skipped).toHaveLength(keys.length);
  });

  it('rejects ids that could escape the directory', async () => {
    for (const id of ['../evil', 'a/b', '.hidden', '', 'x'.repeat(200)])
      await expect(resumap([1], () => 1, { id, key: String, store: fileStore(dir) })).rejects.toBeInstanceOf(StoreError);
  });

  it('refuses a second holder while a live lock exists, then allows it after release', async () => {
    const s = fileStore(dir);
    const l = await s.lock('x', { staleMs: 5000 });
    await expect(fileStore(dir).lock('x', { staleMs: 5000 })).rejects.toBeInstanceOf(LockError);
    await l.release();
    await (await fileStore(dir).lock('x', { staleMs: 5000 })).release();
  });

  it('heartbeat keeps a lock alive past staleMs', async () => {
    const l = await fileStore(dir).lock('x', { staleMs: 200 });
    for (let i = 0; i < 4; i++) { await sleep(100); await l.heartbeat(); }
    await expect(fileStore(dir).lock('x', { staleMs: 200 })).rejects.toBeInstanceOf(LockError);
    await l.release();
  });

  it('recovers a stale lock, and the old holder learns it lost the lock', async () => {
    const old = await fileStore(dir).lock('x', { staleMs: 100 });
    const lockPath = join(dir, 'x', 'lock');
    utimesSync(lockPath, new Date(Date.now() - 10_000), new Date(Date.now() - 10_000));
    const fresh = await fileStore(dir).lock('x', { staleMs: 100 });
    await expect(old.heartbeat()).rejects.toBeInstanceOf(LockError);
    await old.release(); // must not delete the new holder's lock
    expect(existsSync(lockPath)).toBe(true);
    await fresh.heartbeat();
    await fresh.release();
    expect(existsSync(lockPath)).toBe(false);
  });

  it('exactly one of many racing processes wins a stale lock', async () => {
    for (let round = 0; round < 25; round++) {
      const p = join(dir, `r${round}`);
      await fileStore(dir).lock(`r${round}`, { staleMs: 50 });
      const old = new Date(Date.now() - 10_000);
      utimesSync(join(p, 'lock'), old, old);
      const res = await Promise.allSettled(Array.from({ length: 8 }, () => fileStore(dir).lock(`r${round}`, { staleMs: 50 })));
      expect(res.filter((r) => r.status === 'fulfilled')).toHaveLength(1);
      for (const r of res) if (r.status === 'rejected') expect(r.reason).toBeInstanceOf(LockError);
    }
  });

  it('a garbage lock file is treated like any other (stale after staleMs)', async () => {
    const s = fileStore(dir);
    await (await s.lock('g', { staleMs: 100 })).release();
    writeFileSync(join(dir, 'g', 'lock'), 'not json');
    await expect(s.lock('g', { staleMs: 60_000 })).rejects.toBeInstanceOf(LockError);
    await sleep(150);
    await (await s.lock('g', { staleMs: 100 })).release();
  });
});

describe('fileStore hardening', () => {
  it('truncates a torn tail by bytes even when an earlier line has invalid UTF-8', async () => {
    await resumap([1, 2], (n) => n, { id: 'b', key: String, store: fileStore(dir) });
    const log = join(dir, 'b', 'results.jsonl');
    appendFileSync(log, Buffer.from([0xff, 0xfe, 0x0a]));
    appendFileSync(log, '{"k":"9","f":null,"r":"9');
    await resumap([1, 2, 3], (n) => n, { id: 'b', key: String, store: fileStore(dir) });
    const again = await resumap([1, 2, 3], () => { throw new Error('rerun'); }, { id: 'b', key: String, store: fileStore(dir) });
    expect(again.skipped).toHaveLength(3);
  });

  it('fences writes: a holder that lost its lock cannot checkpoint', async () => {
    const s = fileStore(dir);
    const l = await s.lock('f', { staleMs: 100 });
    await s.load('f');
    const old = new Date(Date.now() - 10_000);
    utimesSync(join(dir, 'f', 'lock'), old, old);
    const thief = await fileStore(dir).lock('f', { staleMs: 100 });
    await expect(s.save('f', 'k', { fingerprint: null, result: '1' })).rejects.toBeInstanceOf(LockError);
    await l.release();
    await thief.release();
  });
});
