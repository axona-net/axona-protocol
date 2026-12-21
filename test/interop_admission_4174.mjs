#!/usr/bin/env node
// =====================================================================
// interop_admission_4174.mjs — 4.175.0 net-new admission against the real
// 4.174.0 kernel, both directions (Aster 8b4a564e, Orion 9a54f7b2). Not in
// the test manifest: it extracts the v4.174.0 tag with `git archive` into a
// temp directory and imports AxonaManager from there.
//   old L -> new W: no index, so W counts the whole export, as 4.174.0.
//   new L -> old W: the old W ignores the index and counts the whole export.
// Each direction is run on an ordinary fitting merge (2 + 3 under a cap of 6:
// admitted) and on a shared-history merge (5 shared + 1 new: refused, since the
// side that would count net-new is the old one or has no index).
// Run: node test/interop_admission_4174.mjs
// =====================================================================
import { execFileSync } from 'node:child_process';
import { mkdtempSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { MERGE_WRITE_RESERVE_ENTRIES } from '../src/pubsub/constants.js';
import { splitScene } from './lib/mergeFixture.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const repo = join(here, '..');
const dir = mkdtempSync(join(tmpdir(), 'axona-4174-'));
execFileSync('bash', ['-c', `git -C "${repo}" archive v4.174.0 src test/lib package.json | tar -x -C "${dir}"`]);
symlinkSync(join(repo, 'node_modules'), join(dir, 'node_modules'));
const { AxonaManager: Old } = await import(pathToFileURL(join(dir, 'src/pubsub/AxonaManager.js')).href);
const { sealTestDht: oldSeal } = await import(pathToFileURL(join(dir, 'test/lib/testCapability.mjs')).href);
const { KERNEL_VERSION: oldVer } = await import(pathToFileURL(join(dir, 'src/transport/handshake.js')).href);

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const CAP = MERGE_WRITE_RESERVE_ENTRIES + 6;
console.log(`interop_admission_4174: 4.175.0 against kernel ${oldVer} extracted from v4.174.0`);

async function scene(name, { oldSide, sharedN, ownN, wN = 0 }) {
  const wOpts = { replayCacheSize: CAP, ...(oldSide === 'W' ? { Manager: Old, seal: oldSeal } : {}) };
  const lOpts = oldSide === 'L' ? { Manager: Old, seal: oldSeal } : {};
  const S = await splitScene(name, { wOpts, lOpts });
  const ids = [];
  for (let k = 0; k < (sharedN || wN); k++) ids.push(await S.stamp(S.W, 100 + k));
  if (sharedN) for (const c of S.wRole.cache) S.Ln.am._cachePush(S.lRole, { msgId: c.msgId, publishTs: c.publishTs, json: c.json, seq: c.seq });
  for (let k = 0; k < ownN; k++) ids.push(await S.stamp(S.Ln, 200 + k));
  await S.trigger();
  return { S, ids, refused: S.logs(S.W, 'refused-capacity')[0]?.ctx, admitted: S.logs(S.W, 'merge-admitted')[0]?.ctx };
}

check(`precondition: the extracted kernel is 4.174.0`, oldVer === '4.174.0', oldVer);
for (const oldSide of ['L', 'W']) {
  const dir = oldSide === 'L' ? 'old L -> new W' : 'new L -> old W';
  { const { S, ids, admitted, refused } = await scene(`interop-fit-${oldSide}`, { oldSide, wN: 2, ownN: 3 });
    check(`${dir}: an ordinary fitting merge (2 + 3) is admitted, L demotes, W holds all five`,
      !!admitted && !refused && S.lRole.isRoot === false && ids.every((id) => S.wRole.cacheIds.has(id)), JSON.stringify({ admitted, refused, lRoot: S.lRole.isRoot })); }
  { const { S, refused, admitted } = await scene(`interop-shared-${oldSide}`, { oldSide, sharedN: 5, ownN: 1 });
    check(`${dir}: a shared-history merge (5 shared + 1) is refused on the whole-export count, and L stays root`,
      !!refused && !admitted && S.lRole.isRoot === true, JSON.stringify({ refused, admitted })); }
  { const { S, refused, admitted } = await scene(`interop-over-${oldSide}`, { oldSide, wN: 4, ownN: 3 });
    check(`${dir}: an oversized merge (4 + 3) is refused, and L stays root`, !!refused && !admitted && S.lRole.isRoot === true, JSON.stringify({ refused })); }
}
console.log(`\ninterop_admission_4174: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
