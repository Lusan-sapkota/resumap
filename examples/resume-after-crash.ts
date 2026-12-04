// Interrupt a run, then rerun with the same id: finished items are skipped. Run: node examples/resume-after-crash.ts
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileStore, resumap } from 'resumap';
import { fakeApi } from './_fake-api.ts';

const dir = mkdtempSync(join(tmpdir(), 'resumap-demo-'));
const users = Array.from({ length: 40 }, (_, i) => ({ id: `user-${i}`, n: i }));
let calls = 0;
const options = { id: 'demo', key: (u: { id: string }) => u.id, store: fileStore(dir), concurrency: 4 };
const call = (u: { n: number }) => { calls++; return fakeApi(u.n); };

const stopper = new AbortController();
const first = await resumap(users, call, { ...options, signal: stopper.signal, graceMs: 0,
  onProgress: ({ done }) => { if (done >= 15) stopper.abort(); } });
console.log(`run 1 stopped: ${first.succeeded.length} saved, ${first.remaining.length} remaining, ${calls} calls`);

calls = 0;
const second = await resumap(users, call, options);
console.log(`run 2: ok=${second.ok}, skipped ${second.skipped.length}, ran ${second.succeeded.length}, ${calls} new calls`);
rmSync(dir, { recursive: true, force: true });
