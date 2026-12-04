import { spawn } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';

const worker = join(import.meta.dirname, 'fixtures', 'worker.mjs');
const N = 40;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function start(dir: string, id: string, log: string) {
  const child = spawn(process.execPath, [worker, dir, id, String(N), log], { stdio: ['ignore', 'pipe', 'inherit'] });
  let out = '';
  child.stdout.on('data', (d) => (out += d));
  const exited = new Promise<number | null>((r) => child.on('exit', (c) => r(c)));
  return { child, exited, out: () => out };
}
const lines = (f: string) => (existsSync(f) ? readFileSync(f, 'utf8').split('\n').filter(Boolean) : []);
const checkpointed = (dir: string, id: string) => {
  const f = join(dir, id, 'results.jsonl');
  return new Set(lines(f).flatMap((l) => { try { return [JSON.parse(l).k as string]; } catch { return []; } }));
};

describe('SIGKILL at random points, then resume', () => {
  for (let round = 0; round < 8; round++) {
    it(`round ${round}`, async () => {
      const dir = mkdtempSync(join(tmpdir(), 'resumap-kill-'));
      try {
        const id = 'job';
        const log = join(dir, 'exec.log');
        const crashes = 1 + Math.floor(Math.random() * 3);
        for (let c = 0; c < crashes; c++) {
          const p = start(dir, id, log);
          await sleep(30 + Math.random() * 250);
          p.child.kill('SIGKILL');
          await p.exited;
        }
        const doneBefore = checkpointed(dir, id);
        const execBefore = lines(log).length;
        let final: { ok: boolean; skipped: number; results: number[] } | undefined;
        for (let tries = 0; tries < 20 && !final; tries++) {
          const p = start(dir, id, log);
          await p.exited;
          const parsed = JSON.parse(p.out().trim().split('\n').pop() || '{}');
          if (parsed.error === 'LOCKED') await sleep(150); else final = parsed;
        }
        expect(final?.ok).toBe(true);
        expect(final!.results).toEqual(Array.from({ length: N }, (_, i) => i * 2));
        const rerun = new Set(lines(log).slice(execBefore));
        for (const k of doneBefore) expect(rerun.has(k), `${k} was checkpointed but re-executed`).toBe(false);
        expect(new Set(lines(log)).size).toBe(N);
        for (const l of lines(join(dir, id, 'results.jsonl'))) expect(() => JSON.parse(l)).not.toThrow();
      } finally { rmSync(dir, { recursive: true, force: true }); }
    }, 30_000);
  }
});
