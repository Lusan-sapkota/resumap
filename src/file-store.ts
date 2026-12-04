import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { mkdir, open, readFile, stat, unlink, utimes, type FileHandle } from 'node:fs/promises';
import { join } from 'node:path';
import { LockError, StoreError } from './errors.js';
import type { Store, StoredEntry, StoreLock } from './types.js';

async function syncDir(d: string): Promise<void> {
  try { const h = await open(d, 'r'); try { await h.sync(); } finally { await h.close(); } } catch { /* not supported on this platform */ }
}

const ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

export function fileStore(dir: string): Store {
  const handles = new Map<string, { fh: FileHandle; chain: Promise<void> }>();
  const owners = new Map<string, () => Promise<boolean>>();
  const paths = (id: string) => {
    if (!ID_RE.test(id)) throw new StoreError(`Invalid run id ${JSON.stringify(id)} for fileStore (use [A-Za-z0-9._-], max 128, no leading dot)`);
    const d = join(dir, id);
    return { d, lock: join(d, 'lock'), reclaim: join(d, 'lock.reclaim'), log: join(d, 'results.jsonl') };
  };

  return {
    async lock(id, { staleMs }): Promise<StoreLock> {
      const p = paths(id);
      await mkdir(p.d, { recursive: true });
      const token = randomUUID();
      const body = JSON.stringify({ token, pid: process.pid, host: hostname(), at: new Date().toISOString() });
      const create = async () => { const fh = await open(p.lock, 'wx'); try { await fh.writeFile(body); await fh.sync(); } finally { await fh.close(); } };
      const isStale = async (f: string) => Date.now() - (await stat(f)).mtimeMs > staleMs;
      const held = async () => new LockError(`Run ${JSON.stringify(id)} is locked by another process: ${await readFile(p.lock, 'utf8').catch(() => '?')}`);

      try { await create(); } catch (e) {
        if ((e as NodeJS.ErrnoException).code !== 'EEXIST') throw new StoreError('Cannot create lock', { cause: e });
        let stale = false;
        try { stale = await isStale(p.lock); } catch { /* vanished: retry below */ }
        if (!stale && await stat(p.lock).then(() => true, () => false)) throw await held();
        // Reclaim: only one process at a time may delete a stale lock and re-create it.
        let rfh: FileHandle;
        try { rfh = await open(p.reclaim, 'wx'); } catch (re) {
          if ((re as NodeJS.ErrnoException).code === 'EEXIST') {
            if (await isStale(p.reclaim).catch(() => false)) await unlink(p.reclaim).catch(() => {});
            throw new LockError(`Run ${JSON.stringify(id)} lock is being reclaimed by another process; retry`);
          }
          throw new StoreError('Cannot reclaim lock', { cause: re });
        }
        try {
          if (await stat(p.lock).then(() => isStale(p.lock), () => true)) { await unlink(p.lock).catch(() => {}); }
          try { await create(); } catch (ce) {
            if ((ce as NodeJS.ErrnoException).code === 'EEXIST') throw await held();
            throw new StoreError('Cannot create lock', { cause: ce });
          }
        } finally { await rfh.close(); await unlink(p.reclaim).catch(() => {}); }
      }

      // Token check keeps a holder that lost its lock to staleness from deleting or refreshing the new owner's lock.
      const mine = async () => JSON.parse(await readFile(p.lock, 'utf8')).token === token;
      owners.set(id, () => mine().catch(() => false));
      return {
        async heartbeat() {
          let ok = false;
          try { ok = await mine(); } catch { /* unreadable = lost */ }
          if (!ok) throw new LockError(`Lock for run ${JSON.stringify(id)} was lost`);
          const now = new Date();
          await utimes(p.lock, now, now);
        },
        async release() {
          const h = handles.get(id);
          handles.delete(id);
          owners.delete(id);
          await h?.chain.catch(() => {});
          await h?.fh.close().catch(() => {});
          if (await mine().catch(() => false)) await unlink(p.lock).catch(() => {});
        },
      };
    },

    async load(id) {
      const p = paths(id);
      const entries = new Map<string, StoredEntry>();
      const raw = await readFile(p.log).catch((e: NodeJS.ErrnoException) => { if (e.code === 'ENOENT') return Buffer.alloc(0); throw new StoreError('Cannot read results', { cause: e }); });
      const end = raw.lastIndexOf(0x0a) + 1; // bytes after the last newline are a torn write; offsets must be in bytes
      for (const line of raw.subarray(0, end).toString('utf8').split('\n')) {
        if (!line) continue;
        try {
          const { k, f, r } = JSON.parse(line);
          if (typeof k === 'string' && typeof r === 'string' && (f === null || typeof f === 'string')) entries.set(k, { fingerprint: f, result: r });
        } catch { /* corrupt interior line: ignore */ }
      }
      // Truncating here keeps the next append from gluing onto a partial line.
      const fh = await open(p.log, 'a+');
      if (end < raw.length) await fh.truncate(end);
      if (raw.length === 0) await syncDir(p.d); // persist the new file's directory entry
      handles.set(id, { fh, chain: Promise.resolve() });
      return entries;
    },

    async save(id, key, entry) {
      const h = handles.get(id);
      if (!h) throw new StoreError('save called without load/lock');
      // Fencing: a process that lost its lock (stalled, suspended) must not keep writing checkpoints.
      if (!(await owners.get(id)?.())) throw new LockError(`Lock for run ${JSON.stringify(id)} was lost`);
      const line = JSON.stringify({ k: key, f: entry.fingerprint, r: entry.result }) + '\n';
      const op = h.chain.then(async () => { await h.fh.appendFile(line); await h.fh.sync(); });
      h.chain = op.catch(() => {});
      await op;
    },
  };
}
