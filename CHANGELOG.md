# Changelog

All notable changes to this project are documented here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow [SemVer](https://semver.org/).

## [0.1.0] - 2026-12-04

First release.

### Added
- `resumap(items, fn, options)`: a `Promise.all(items.map(fn))` replacement that returns `results` in input order plus `succeeded`, `failed`, `skipped` and `remaining`.
- Concurrency cap and a sliding-window cap on task starts; retries count against the rate limit.
- Adaptive backoff: a `RateLimitError` (or `RateLimitError.from(response)`) pauses all starts for `Retry-After` (seconds or HTTP date, capped by `maxPauseMs`), halves concurrency once per pause, then recovers gradually.
- Retries with exponential backoff and full jitter, `shouldRetry`, and a separate `rateLimitRetries` allowance.
- Checkpoint and resume by run `id`, with `fileStore` (append-only fsynced log, torn-write recovery, heartbeat lock with stale-lock reclaim and write fencing) and `memoryStore`; a small `Store` interface for custom stores.
- Per-attempt `timeoutMs`, `AbortSignal` support, graceful shutdown with `graceMs`, and typed `AbortError`, `TimeoutError`, `StoreError`, `LockError`, `DuplicateKeyError`, `SerializationError`.
- Stable `idempotencyKey` per item across retries and restarts; optional `fingerprint` to rerun items whose data changed.
- `onProgress` and `onEvent` observability.
- Examples in `examples/`, including a Redis-backed `Store`.

### Guarantees and limits
- At-least-once execution, never exactly-once. See the README for the full list, including lock behavior when a process stalls and `fileStore` filesystem requirements.

[0.1.0]: https://github.com/Lusan-sapkota/resumap/releases/tag/v0.1.0
