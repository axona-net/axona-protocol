#!/usr/bin/env node
// =====================================================================
// interop_two_roots_4175.mjs — Two Roots, One Winner against the real
// 4.175.0 kernel, each side in turn (Aster c9ba1ea0, Orion 13bfcfa2 and
// 2cba9fba: one mixed-version check before release). Not in the test
// manifest: it extracts the v4.175.0 tag with `git archive` into a temp
// directory and imports AxonaManager from there, as interop_admission_4174.
//
// A is the closer node at epoch 5, B the farther at epoch 6.
//   [M] both hold bodies; B verifies, and again one second later.
//       old/old moves the root twice (the incident). Any pairing with ONE
//       new side moves it once.
//   [E] neither holds anything; each hears the other's beacon, both orders.
//       old/old ends with NO root. Every pairing with one new side ends with one.
//   [R] rollout: one side upgraded, nothing stored, then the first signed write
//       at A, with both beacons heard and with only A hearing.
// Manager fixtures on an in-memory wire. Not a wire test.
// Run: node test/interop_two_roots_4175.mjs
// =====================================================================
import { execFileSync } from 'node:child_process';
import { mkdtempSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { splitScene, idHex } from './lib/mergeFixture.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const repo = join(here, '..');
const dir = mkdtempSync(join(tmpdir(), 'axona-4175-'));
execFileSync('bash', ['-c', `git -C "${repo}" archive v4.175.0 src test/lib package.json | tar -x -C "${dir}"`]);
symlinkSync(join(repo, 'node_modules'), join(dir, 'node_modules'));
const { AxonaManager: Old } = await import(pathToFileURL(join(dir, 'src/pubsub/AxonaManager.js')).href);
const { sealTestDht: oldSeal } = await import(pathToFileURL(join(dir, 'test/lib/testCapability.mjs')).href);
const { KERNEL_VERSION: oldVer } = await import(pathToFileURL(join(dir, 'src/transport/handshake.js')).href);

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
console.log(`interop_two_roots_4175: this branch against kernel ${oldVer} extracted from v4.175.0`);
check('precondition: the extracted kernel is 4.175.0', oldVer === '4.175.0', oldVer);

const OLD = { cutover: true, Manager: Old, seal: oldSeal }, NEW = { cutover: true };
async function pair(name, aOld, bOld) {
  const S = await splitScene(name, { wOpts: aOld ? OLD : NEW, lOpts: bOld ? OLD : NEW });
  S.wRole.epoch = 5; S.lRole.epoch = 6;
  S.W.am.saturated = () => false; S.Ln.am.saturated = () => false;
  S.a = () => S.W.am.axonRoles.get(S.Lt.topicId); S.b = () => S.Ln.am.axonRoles.get(S.Lt.topicId);
  S.transfers = () => S.logs(S.W, 'merge-step5').length + S.logs(S.Ln, 'merge-step5').length;
  S.up = (n) => (n.am._upstream.get(S.Lt.topicId) || [])[0] || null;
  return S;
}
const names = (aOld, bOld) => `${aOld ? 'old' : 'new'} A, ${bOld ? 'old' : 'new'} B`;

console.log('\n[M] both hold bodies; B verifies, then again one second later');
for (const [aOld, bOld] of [[true, true], [false, true], [true, false], [false, false]]) {
  const S = await pair(`i2r-m-${+aOld}${+bOld}`, aOld, bOld);
  const ids = [await S.stamp(S.W, 1), await S.stamp(S.W, 2), await S.stamp(S.Ln, 3)];
  await S.trigger(); S.fab.clock += 1000; await S.trigger();
  const r = { aRoot: S.a()?.isRoot === true, bRoot: S.b()?.isRoot === true, transfers: S.transfers(), aEpoch: S.a()?.epoch, bEpoch: S.b()?.epoch };
  const holder = r.aRoot ? S.a() : S.b();
  r.bodies = ids.every((id) => holder?.cacheIds.has(id));
  if (aOld && bOld) check(`${names(aOld, bOld)} (control, the incident): the root moves TWICE and ends back on A at epoch 7`, r.transfers === 2 && r.aRoot && !r.bRoot && r.aEpoch === 7, JSON.stringify(r));
  else check(`${names(aOld, bOld)}: ONE transfer, B is the one root, every body is at B`, r.transfers === 1 && !r.aRoot && r.bRoot && r.bodies, JSON.stringify(r));
}

console.log('\n[E] neither holds anything; each hears the other\'s beacon');
let seq = 0;
const beacon = (S, to, from, epoch) => to.am._onRootBeacon({ root: idHex(from.id), topics: [idHex(S.Lt.topicId)], epochs: [epoch], beaconId: `b-${++seq}-${S.fab.clock}`, layer: 0 }, { targetId: to.id, isTerminal: false, hopCount: 1, fromId: idHex(from.id) });
const observed = {};
for (const [aOld, bOld] of [[true, true], [false, true], [true, false], [false, false]]) for (const order of ['ab', 'ba']) {
  const S = await pair(`i2r-e-${+aOld}${+bOld}-${order}`, aOld, bOld);
  const send = { a: () => beacon(S, S.W, S.Ln, 6), b: () => beacon(S, S.Ln, S.W, 5) };
  for (const k of order === 'ab' ? ['a', 'b'] : ['b', 'a']) send[k]();
  await S.fab.settle(); S.fab.clock += 1000; await S.trigger();
  const roots = (S.a()?.isRoot === true ? 1 : 0) + (S.b()?.isRoot === true ? 1 : 0);
  observed[`${names(aOld, bOld)}, ${order}`] = { roots, aRoot: S.a()?.isRoot === true, bRoot: S.b()?.isRoot === true, aUp: S.up(S.W), reciprocal: S.up(S.W) === idHex(S.lId).toLowerCase() && S.up(S.Ln) === idHex(S.wId).toLowerCase() };
}
const of = (p) => Object.entries(observed).filter(([k]) => k.startsWith(p)).map(([, v]) => v);
check('old A, old B (control): BOTH step down, in both beacon orders. No root, upstream A to B and B to A', of('old A, old B').every((v) => v.roots === 0 && v.reciprocal), JSON.stringify(of('old A, old B')));
check('new A, new B: one root (B), no reciprocal upstream, both orders', of('new A, new B').every((v) => v.roots === 1 && v.bRoot && !v.reciprocal), JSON.stringify(of('new A, new B')));
check('old A, new B: one root (B), both orders. The new B does not step down to the lower epoch, and the old A yields on epoch as it always did', of('old A, new B').every((v) => v.roots === 1 && v.bRoot && !v.reciprocal), JSON.stringify(of('old A, new B')));
check('new A, old B: the OLD B still steps down on distance while the new A yields on epoch. B\'s confirming SUB reaches A, which holds toward B and is the closer of the two: A releases the hold and takes the root. ONE root (A), where 4.175.0 leaves none', of('new A, old B').every((v) => v.roots === 1 && v.aRoot && !v.bRoot && v.aUp === null), JSON.stringify(of('new A, old B')));

console.log('\n[R] rollout: one side upgraded, nothing stored, then the FIRST signed write at A (Aster f63cd281)');
const first = {};
for (const [aOld, bOld] of [[false, true], [true, false]]) for (const heard of ['both', 'onlyA']) {
  const S = await pair(`i2r-r-${+aOld}${+bOld}-${heard}`, aOld, bOld);
  beacon(S, S.W, S.Ln, 6); if (heard === 'both') beacon(S, S.Ln, S.W, 5);
  await S.fab.settle(); S.fab.clock += 1000; await S.trigger();
  const before = { aRoot: S.a()?.isRoot === true, bRoot: S.b()?.isRoot === true };
  const id = await S.stamp(S.W, 20);
  const after = { aRoot: S.a()?.isRoot === true, bRoot: S.b()?.isRoot === true, atA: S.a()?.cacheIds?.has(id) === true, atB: S.b()?.cacheIds?.has(id) === true, aEpoch: S.a()?.epoch };
  first[`${names(aOld, bOld)}, ${heard}`] = { before, after, roots: +after.aRoot + +after.bRoot, held: after.atA || after.atB };
}
const fr = (k) => first[k];
check('new A, old B, both hear: ONE root (A) before the write and after, and the write is stored at it',
  fr('new A, old B, both').before.aRoot && !fr('new A, old B, both').before.bRoot && fr('new A, old B, both').roots === 1 && fr('new A, old B, both').after.atA, JSON.stringify(fr('new A, old B, both')));
check('new A, old B, ONLY A hears: KNOWN GAP in a mixed fleet. The new A yields to the old B through a round and holds toward it. The OLD B then names A on distance and steps down directly, as 4.175.0 does. No root, and the first write at A is stored NOWHERE while A holds (up to one hold, 300 s). On 4.175.0 both ways round there is no root either, but A is not held and the first write promotes it. Nothing an upgraded A can read tells it that B gave up',
  !fr('new A, old B, onlyA').before.aRoot && !fr('new A, old B, onlyA').before.bRoot && fr('new A, old B, onlyA').roots === 0 && !fr('new A, old B, onlyA').held, JSON.stringify(fr('new A, old B, onlyA')));
check('old A, new B, only A hears: the old A steps down directly; the new B names it on distance and OFFERS, where 4.175.0 stepped down too and left no root. The old A accepts the hand-over and B steps down at its last step. ONE root (A); the first write is stored at it',
  fr('old A, new B, onlyA').before.aRoot && !fr('old A, new B, onlyA').before.bRoot && fr('old A, new B, onlyA').roots === 1 && fr('old A, new B, onlyA').after.atA, JSON.stringify(fr('old A, new B, onlyA')));
check('old A, new B, both hear: ONE root (B) before the write. The OLD A holds no hold toward a farther root, so the first bare write PROMOTES it at epoch 7 beside B, and the write is stored at A. An upgraded B cannot prevent what an old A does; this ends when A is upgraded. The write is not lost',
  fr('old A, new B, both').before.bRoot && !fr('old A, new B, both').before.aRoot && fr('old A, new B, both').after.aRoot && fr('old A, new B, both').after.aEpoch === 7 && fr('old A, new B, both').after.atA, JSON.stringify(fr('old A, new B, both')));

console.log(`\ninterop_two_roots_4175: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
