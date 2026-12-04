import { AbortError } from './errors.js';

export interface Slot { release(): void }
interface Waiter { resolve(s: Slot): void; reject(e: unknown): void }

export class Scheduler {
  #inflight = 0;
  #cap: number;
  readonly #max: number;
  readonly #min: number;
  readonly #rate: { limit: number; intervalMs: number } | undefined;
  #successes = 0;
  #pausedUntil = 0;
  #starts: number[] = [];
  #queue: Waiter[] = [];
  #head = 0;
  #timer: NodeJS.Timeout | undefined;
  #closed: unknown;
  #isClosed = false;

  constructor(o: { max: number; min: number; rate?: { limit: number; intervalMs: number } | undefined }) {
    this.#cap = this.#max = o.max;
    this.#min = Math.min(o.min, o.max);
    this.#rate = o.rate;
  }

  get concurrency(): number { return this.#cap; }

  acquire(): Promise<Slot> {
    if (this.#isClosed) return Promise.reject(this.#closed);
    return new Promise((resolve, reject) => { this.#queue.push({ resolve, reject }); this.#pump(); });
  }

  // Halve only once per pause window so a burst of simultaneous 429s doesn't collapse concurrency to 1.
  penalize(ms: number): { until: number; concurrency: number } {
    const now = Date.now();
    if (now >= this.#pausedUntil) this.#cap = Math.max(this.#min, Math.floor(this.#cap / 2));
    this.#pausedUntil = Math.max(this.#pausedUntil, now + ms);
    this.#successes = 0;
    return { until: this.#pausedUntil, concurrency: this.#cap };
  }

  // Additive increase: one extra slot after as many consecutive successes as the current cap.
  success(): void {
    if (this.#cap >= this.#max) return;
    if (++this.#successes >= this.#cap) { this.#cap++; this.#successes = 0; this.#pump(); }
  }

  close(reason: unknown = new AbortError()): void {
    if (this.#isClosed) return;
    this.#isClosed = true;
    this.#closed = reason;
    clearTimeout(this.#timer);
    this.#timer = undefined;
    for (const w of this.#queue.splice(0).slice(this.#head)) w.reject(reason);
    this.#head = 0;
  }

  #pump(): void {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    while (this.#queue.length > this.#head && !this.#isClosed) {
      const now = Date.now();
      if (this.#inflight >= this.#cap) return; 
      if (now < this.#pausedUntil) return this.#arm(this.#pausedUntil - now);
      if (this.#rate) {
        const cutoff = now - this.#rate.intervalMs;
        while (this.#starts.length > 0 && this.#starts[0]! <= cutoff) this.#starts.shift();
        if (this.#starts.length >= this.#rate.limit) return this.#arm(this.#starts[0]! + this.#rate.intervalMs - now);
        this.#starts.push(now);

      }
      this.#inflight++;
      let released = false;
      const w = this.#queue[this.#head++]!;
      if (this.#head > 1024 && this.#head * 2 > this.#queue.length) { this.#queue = this.#queue.slice(this.#head); this.#head = 0; } // compact so dequeue stays O(1) amortized
      w.resolve({
        release: () => { if (!released) { released = true; this.#inflight--; this.#pump(); } },
      });
    }
  }

  #arm(ms: number): void {
    this.#timer = setTimeout(() => this.#pump(), Math.min(Math.max(1, ms), 2 ** 31 - 1)) // longer delays overflow setTimeout and fire at once;
  }
}
