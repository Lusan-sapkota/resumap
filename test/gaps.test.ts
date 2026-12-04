import { spawn } from 'node:child_process';
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import * as api from '../src/index.js';
import { AbortError, fileStore, resumap, StoreError } from '../src/index.js';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('input handling', () => {
  it('runs every slot of a sparse array', async () => {
    const r = await resumap(new Array(3), () => 1);
    expect(r.results).toEqual([1, 1, 1]);
  });

  it('ignores mutation of the input array during the run', async () => {
    const items = [1, 2, 3];
    const r = await resumap(items, async (n) => { items.length = 0; await sleep(1); return n; }, { concurrency: 1 });
    expect(r.results).toEqual([1, 2, 3]);
  });

  it('handles 100k items without quadratic slowdown', async () => {
    const t = Date.now();
    const r = await resumap(Array.from({ length: 100_000 }, (_, i) => i), (n) => n, { concurrency: 50 });
    expect(r.ok).toBe(true);
    expect(Date.now() - t).toBeLessThan(5000);
  }, 20_000);

  it('a throwing key function rejects before any task runs', async () => {
    let ran = false;
    await expect(resumap([1], () => { ran = true; return 1; }, { key: () => { throw new Error('bad key'); } })).rejects.toThrow('bad key');
    expect(ran).toBe(false);
  });

  it('rejects empty and non-string keys', async () => {
    await expect(resumap([1], () => 1, { key: () => '' })).rejects.toThrow(TypeError);
    await expect(resumap([1], () => 1, { key: (() => 5) as unknown as (x: number) => string })).rejects.toThrow(TypeError);
  });
});

describe('callbacks and thrown values', () => {
  it('async observers that reject cause no unhandled rejection', async () => {
    const seen: unknown[] = [];
    const h = (e: unknown) => seen.push(e);
    process.on('unhandledRejection', h);
    try {
      await resumap([1, 2], () => 1, { onEvent: async () => { throw new Error('x'); }, onProgress: async () => { throw new Error('y'); } });
      await sleep(30);
    } finally { process.off('unhandledRejection', h); }
    expect(seen).toEqual([]);
  });

  it('a throwing shouldRetry fails that item only and never rejects the run', async () => {
    const r = await resumap([1, 2], async (n) => { if (n === 1) throw new Error('x'); await sleep(20); return n; }, { concurrency: 2, shouldRetry: () => { throw new Error('bad'); } });
    expect(r.results).toEqual([undefined, 2]);
    expect(r.failed[0]!.attempts).toBe(1);
  });

  it('keeps non-Error thrown values as the failure', async () => {
    for (const v of ['str', 42, null, undefined, { code: 1 }]) {
      const r = await resumap([1], () => { throw v; }, { retries: 0 });
      expect(r.failed[0]!.error).toBe(v);
    }
  });

  it('aborted attempts see an AbortError as signal.reason', async () => {
    let sig!: AbortSignal;
    await resumap([1], (_n, c) => { sig = c.signal; return new Promise(() => {}); }, { signal: AbortSignal.timeout(20), graceMs: 0 });
    expect(sig.reason).toBeInstanceOf(AbortError);
  });
});

describe('stores', () => {
  it('an unusable store directory surfaces as StoreError', async () => {
    const d = mkdtempSync(join(tmpdir(), 'resumap-g-'));
    try {
      writeFileSync(join(d, 'file'), '');
      await expect(resumap([1], () => 1, { id: 'a', key: String, store: fileStore(join(d, 'file', 'sub')) })).rejects.toBeInstanceOf(StoreError);
    } finally { rmSync(d, { recursive: true, force: true }); }
  });

  it('an already-aborted signal with a store still takes and releases the lock cleanly', async () => {
    const d = mkdtempSync(join(tmpdir(), 'resumap-g-'));
    try {
      const o = { id: 'a', key: String, store: fileStore(d), signal: AbortSignal.abort() };
      const r = await resumap([1, 2], () => 1, o);
      expect(r.remaining).toHaveLength(2);
      expect(existsSync(join(d, 'a', 'lock'))).toBe(false);
      expect((await resumap([1, 2], () => 1, { id: 'a', key: String, store: fileStore(d) })).ok).toBe(true);
    } finally { rmSync(d, { recursive: true, force: true }); }
  });
});

describe('public surface', () => {
  it('exports exactly the documented names', () => {
    expect(Object.keys(api).sort()).toEqual([
      'AbortError', 'DuplicateKeyError', 'LockError', 'RateLimitError', 'ResumapError', 'SerializationError',
      'StoreError', 'TimeoutError', 'fileStore', 'memoryStore', 'parseRetryAfter', 'resumap',
    ]);
  });

  it('uses no `any` in the source', () => {
    const dir = join(import.meta.dirname, '..', 'src');
    for (const f of readdirSync(dir)) expect(readFileSync(join(dir, f), 'utf8'), f).not.toMatch(/:\s*any\b|<any>|\bas any\b|any\[\]/);
  });
});

describe('documented SIGTERM recipe, in a real process', () => {
  it('stops cleanly on SIGTERM, saves what finished, and resumes to completion', async () => {
    const d = mkdtempSync(join(tmpdir(), 'resumap-sig-'));
    const worker = join(import.meta.dirname, 'fixtures', 'worker.mjs');
    const log = join(d, 'exec.log');
    const start = (mode?: string) => {
      const c = spawn(process.execPath, [worker, d, 'job', '400', log, ...(mode ? [mode] : [])], { stdio: ['ignore', 'pipe', 'inherit'] });
      let out = ''; c.stdout.on('data', (x) => (out += x));
      return { c, done: new Promise<number | null>((r) => c.on('exit', r)), out: () => out };
    };
    try {
      const a = start('graceful');
      const resultsFile = join(d, 'job', 'results.jsonl');
      while (!existsSync(resultsFile) || readFileSync(resultsFile, 'utf8').split('\n').length < 6) await sleep(5);
      a.c.kill('SIGTERM');
      expect(await a.done).toBe(0);
      const first = JSON.parse(a.out().trim().split('\n').pop()!);
      expect(first.aborted).toBe(true);
      expect(first.remaining).toBeGreaterThan(0);
      expect(first.done + first.remaining).toBe(400);
      expect(existsSync(join(d, 'job', 'lock'))).toBe(false);
      const saved = readFileSync(join(d, 'job', 'results.jsonl'), 'utf8').trim().split('\n').length;
      expect(saved).toBe(first.done);

      const execBefore = readFileSync(log, 'utf8').split('\n').filter(Boolean).length;
      const b = start();
      await b.done;
      const second = JSON.parse(b.out().trim().split('\n').pop()!);
      expect(second.ok).toBe(true);
      expect(second.skipped).toBe(saved);
      expect(second.results).toEqual(Array.from({ length: 400 }, (_, i) => i * 2));
      expect(readFileSync(log, 'utf8').split('\n').filter(Boolean).length - execBefore).toBe(400 - saved);
    } finally { rmSync(d, { recursive: true, force: true }); }
  }, 30_000);
});
