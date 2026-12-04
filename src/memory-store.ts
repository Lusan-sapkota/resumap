import { LockError } from './errors.js';
import type { Store, StoredEntry } from './types.js';

export function memoryStore(): Store {
  const runs = new Map<string, { locked: boolean; entries: Map<string, StoredEntry> }>();
  const run = (id: string) => { let r = runs.get(id); if (!r) runs.set(id, (r = { locked: false, entries: new Map() })); return r; };
  return {
    async lock(id) {
      const r = run(id);
      if (r.locked) throw new LockError(`Run ${JSON.stringify(id)} is already running`);
      r.locked = true;
      return { heartbeat: async () => {}, release: async () => { r.locked = false; } };
    },
    async load(id) { return new Map(run(id).entries); },
    async save(id, key, entry) { run(id).entries.set(key, { ...entry }); },
  };
}
