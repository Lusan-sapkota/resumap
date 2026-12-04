export interface HeadersLike { get(name: string): string | null }
export interface ResponseLike { status: number; headers: HeadersLike }

export class ResumapError extends Error {
  readonly code: string;
  constructor(code: string, message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
    this.code = code;
  }
}

export class AbortError extends ResumapError {
  constructor(message = 'Aborted', options?: { cause?: unknown }) { super('ABORTED', message, options); }
}
export class TimeoutError extends ResumapError {
  readonly timeoutMs: number;
  constructor(timeoutMs: number) { super('TIMEOUT', `Attempt timed out after ${timeoutMs}ms`); this.timeoutMs = timeoutMs; }
}
export class StoreError extends ResumapError {
  constructor(message: string, options?: { cause?: unknown }) { super('STORE', message, options); }
}
export class LockError extends ResumapError {
  constructor(message: string, options?: { cause?: unknown }) { super('LOCKED', message, options); }
}
export class DuplicateKeyError extends ResumapError {
  readonly itemKey: string;
  constructor(itemKey: string, first: number, second: number) {
    super('DUPLICATE_KEY', `Duplicate key ${JSON.stringify(itemKey)} at indexes ${first} and ${second}`);
    this.itemKey = itemKey;
  }
}
export class SerializationError extends ResumapError {
  constructor(message: string) { super('SERIALIZATION', message); }
}

export class RateLimitError extends ResumapError {
  readonly retryAfterMs: number | undefined;
  constructor(message = 'Rate limited', options: { retryAfterMs?: number | undefined; cause?: unknown } = {}) {
    super('RATE_LIMITED', message, options.cause === undefined ? undefined : { cause: options.cause });
    this.retryAfterMs = options.retryAfterMs;
  }
  static from(res: ResponseLike, now: number = Date.now()): RateLimitError {
    return new RateLimitError(`HTTP ${res.status}`, { retryAfterMs: parseRetryAfter(res.headers.get('retry-after'), now) });
  }
}

export function parseRetryAfter(value: string | null | undefined, now: number = Date.now()): number | undefined {
  const v = value?.trim();
  if (!v) return undefined;
  if (/^\d+(\.\d+)?$/.test(v)) return Math.round(Number(v) * 1000);
  const t = Date.parse(v);
  return Number.isNaN(t) ? undefined : Math.max(0, t - now);
}
