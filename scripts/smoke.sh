#!/bin/sh
# Installs the packed tarball into a clean project and checks runtime + types.
set -e
root=$(pwd)
tmp=$(mktemp -d)
npm pack --silent --pack-destination "$tmp" >/dev/null
cd "$tmp"
npm init -y >/dev/null
npm i --silent ./resumap-*.tgz typescript @types/node >/dev/null
cat > a.mts <<'TS'
import { resumap, memoryStore, RateLimitError } from 'resumap';
const run = await resumap([1, 2, 3], async (n, { attempt }) => `${n}:${attempt}`, { concurrency: 2, store: memoryStore(), id: 's', key: String });
const first: string | undefined = run.results[0];
if (first !== '1:1' || !run.ok || !(new RateLimitError() instanceof Error)) throw new Error('smoke failed');
// @ts-expect-error item type flows into the callback
resumap([1], (s: string) => s);
TS
npx tsc --noEmit --strict --module nodenext --moduleResolution nodenext --target es2023 --skipLibCheck a.mts
node a.mts
echo "smoke ok"
rm -rf "$tmp"; cd "$root"
