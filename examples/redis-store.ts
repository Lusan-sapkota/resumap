import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { promisify } from 'node:util';
import { LockError, type Store, type StoredEntry } from '../src/index.js';

const exec = promisify(execFile);

export function redisCliStore(opts: { url?: string; prefix?: string } = {}): Store {
  const prefix = opts.prefix ?? 'resumap';
  const base = opts.url ? ['-u', opts.url] : [];
  const cli = async (...args: string[]) => (await exec('redis-cli', [...base, '--raw', ...args], { maxBuffer: 1 << 28 })).stdout.replace(/\n$/, '');
  const resultsKey = (id: string) => `${prefix}:${id}:results`;
  const lockKey = (id: string) => `${prefix}:${id}:lock`;
  const ifOwner = (act: string) => `if redis.call('get', KEYS[1]) == ARGV[1] then ${act} else return 0 end`;

  return {
    async lock(id, { staleMs }) {
      const token = randomUUID();
      if ((await cli('SET', lockKey(id), token, 'NX', 'PX', String(staleMs))) !== 'OK') throw new LockError(`Run ${id} is locked`);
      return {
        async heartbeat() {
          if ((await cli('EVAL', ifOwner(`return redis.call('pexpire', KEYS[1], ARGV[2])`), '1', lockKey(id), token, String(staleMs))) !== '1') throw new LockError('lock lost');
        },
        async release() { await cli('EVAL', ifOwner(`return redis.call('del', KEYS[1])`), '1', lockKey(id), token); },
      };
    },
    async load(id) {
      const out = await cli('HGETALL', resultsKey(id));
      const lines = out === '' ? [] : out.split('\n');
      const m = new Map<string, StoredEntry>();
      for (let i = 0; i + 1 < lines.length; i += 2) m.set(JSON.parse(lines[i]!), JSON.parse(lines[i + 1]!));
      return m;
    },
    async save(id, key, entry) { await cli('HSET', resultsKey(id), JSON.stringify(key), JSON.stringify(entry)); },
  };
}
