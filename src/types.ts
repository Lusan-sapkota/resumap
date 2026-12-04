export interface StoredEntry {
  fingerprint: string | null;
  result: string;
}

export interface StoreLock {
  heartbeat(): Promise<void>;
  release(): Promise<void>;
}

export interface Store {
  lock(runId: string, opts: { staleMs: number }): Promise<StoreLock>;
  load(runId: string): Promise<Map<string, StoredEntry>>;
  save(runId: string, key: string, entry: StoredEntry): Promise<void>;
}

export interface TaskContext {
  index: number;
  key: string;
  attempt: number;
  signal: AbortSignal;
  idempotencyKey: string;
}
export type TaskFn<T, R> = (item: T, ctx: TaskContext) => Promise<R> | R;

export interface Progress { done: number; failed: number; skipped: number; total: number }

export type ResumapEvent =
  | { type: 'resumed'; skipped: number; total: number }
  | { type: 'retry'; key: string; index: number; attempt: number; delayMs: number; error: unknown }
  | { type: 'rate-pause'; key: string; delayMs: number; until: number; concurrency: number }
  | { type: 'item-done'; key: string; index: number; attempts: number }
  | { type: 'item-failed'; key: string; index: number; attempts: number; error: unknown }
  | { type: 'shutdown'; reason: 'abort' | 'error' }
  | { type: 'done'; progress: Progress; aborted: boolean };

export interface ResumapOptions<T> {
  id?: string;
  key?: (item: T, index: number) => string;
  fingerprint?: (item: T) => string;
  store?: Store;
  concurrency?: number | { max: number; min?: number };
  rate?: { limit: number; intervalMs: number };
  retries?: number;
  rateLimitRetries?: number;
  backoff?: { baseMs?: number; maxMs?: number };
  shouldRetry?: (error: unknown, info: { attempt: number; key: string; index: number }) => boolean;
  timeoutMs?: number;
  maxPauseMs?: number;
  signal?: AbortSignal;
  graceMs?: number;
  lockStaleMs?: number;
  onProgress?: (p: Progress) => void;
  onEvent?: (e: ResumapEvent) => void;
}

export interface Succeeded<T, R> { item: T; index: number; key: string; result: R; attempts: number }
export interface Failed<T> { item: T; index: number; key: string; error: unknown; attempts: number }
export interface Remaining<T> { item: T; index: number; key: string }

export interface RunResult<T, R> {
  id: string;
  results: (R | undefined)[];
  succeeded: Succeeded<T, R>[];
  failed: Failed<T>[];
  skipped: Succeeded<T, R>[];
  remaining: Remaining<T>[];
  aborted: boolean;
  ok: boolean;
}
