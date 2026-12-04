import { SerializationError } from './errors.js';

// Stricter than JSON.stringify so a resumed result is always identical to the fresh one (no Date->string, NaN->null).
export function serialize(value: unknown, key: string): string {
  walk(value, '$', new Set(), key);
  return JSON.stringify(value);
}

function fail(path: string, key: string, why: string): never {
  throw new SerializationError(`Result for key ${JSON.stringify(key)} is not JSON-serializable at ${path}: ${why}`);
}

function walk(v: unknown, path: string, seen: Set<object>, key: string): void {
  if (v === null || typeof v === 'string' || typeof v === 'boolean') return;
  if (typeof v === 'number') { if (!Number.isFinite(v)) fail(path, key, `${v}`); return; }
  if (typeof v !== 'object') fail(path, key, typeof v);
  if (seen.has(v)) fail(path, key, 'circular reference');
  seen.add(v);
  if (Array.isArray(v)) v.forEach((x, i) => walk(x, `${path}[${i}]`, seen, key));
  else {
    const proto = Object.getPrototypeOf(v);
    if (proto !== Object.prototype && proto !== null) fail(path, key, `non-plain object (${v.constructor?.name ?? 'unknown'})`);
    for (const [k, x] of Object.entries(v)) walk(x, `${path}.${k}`, seen, key);
  }
  seen.delete(v);
}
