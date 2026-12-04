// Offline stand-in for a paid API: random latency, occasional failures.
export const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

export async function fakeApi(id: number, opts: { failRate?: number; ms?: number } = {}): Promise<{ id: number; value: string }> {
  await sleep(10 + Math.random() * (opts.ms ?? 40));
  if (Math.random() < (opts.failRate ?? 0)) throw new Error(`HTTP 503 for ${id}`);
  return { id, value: `result-${id}` };
}
