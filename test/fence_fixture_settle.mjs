#!/usr/bin/env node
// =====================================================================
// fence_fixture_settle.mjs — the merge fixture's settle() waits on WORK
// (council 1ed7d2c4; Orion ee96d887, Aster 6bc38555).
//
// Fabric.settle() returned once the wire queue had been empty for two
// passes of four macrotask turns. The merge header is emitted from a
// `.then` on _mergeManifestHash that starts after its handler returns,
// so under load a scene's trigger() returned with W at merge-pull-start
// and L still root, and the checks that followed read a round in
// progress. Aster reproduced it by holding that one promise.
//
//   A  the header hash is HELD: trigger() does not return; released, the
//      round completes and trigger() returns after it
//   B  held for ever: settle() throws within its bound and names what is
//      pending
//
// Run: node test/fence_fixture_settle.mjs
// =====================================================================
import { splitScene } from './lib/mergeFixture.mjs';

let passed = 0, failed = 0;
const check = (label, ok, x = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + x}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const hold = (node) => { let release; const gate = new Promise((r) => { release = r; }); const f0 = node.am._mergeManifestHash; node.am._mergeManifestHash = (...a) => gate.then(() => f0(...a)); return release; };

console.log('fence_fixture_settle: settle() waits on in-flight work, with a bound');
{ // A
  const S = await splitScene('fixture-settle-a');
  await S.stamp(S.W, 1); await S.stamp(S.Ln, 2);
  const release = hold(S.Ln);
  let returned = false; const t = S.trigger().then(() => { returned = true; });
  await wait(400);
  check('A with L\'s header hash HELD, the round has started and is not complete', S.logs(S.W, 'merge-pull-start').length === 1 && S.logs(S.W, 'merge-complete').length === 0 && S.lRole.isRoot === true, JSON.stringify({ start: S.logs(S.W, 'merge-pull-start').length, complete: S.logs(S.W, 'merge-complete').length }));
  check('A trigger() has NOT returned: the wire is empty and work is still in flight', returned === false && S.fab.queue.length === 0 && S.Ln.detached >= 1, JSON.stringify({ returned, wire: S.fab.queue.length, detached: S.Ln.detached }));
  release(); await t;
  check('A released: trigger() returns only after the round completed', returned === true && S.logs(S.W, 'merge-complete').length === 1 && S.lRole.isRoot === false);
  check('A and nothing is left in flight', S.W.detached === 0 && S.Ln.detached === 0 && S.fab.queue.length === 0);
}
{ // B
  const S = await splitScene('fixture-settle-b');
  await S.stamp(S.W, 1); await S.stamp(S.Ln, 2);
  const release = hold(S.Ln);
  S.fab.settleTimeoutMs = 500;
  let err = null; const t0 = Date.now();
  try { await S.trigger(); } catch (e) { err = e; }
  const took = Date.now() - t0;
  check('B held for ever: settle() THROWS within its bound', !!err && took < 5000, JSON.stringify({ threw: !!err, took }));
  check('B and the error names what was pending', !!err && /still in flight/.test(err.message) && /detached=1/.test(err.message), String(err && err.message));
  S.fab.settleTimeoutMs = 30_000; release(); await S.fab.settle();
  check('B released afterwards, the same scene runs to completion', S.logs(S.W, 'merge-complete').length === 1 && S.lRole.isRoot === false);
}
console.log(`\nfence_fixture_settle: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
