#!/usr/bin/env node
// =====================================================================
// interop_catch_up_41771.mjs — reader catch-up (Republish v0.10, r14) against
// the REAL 4.177.1 kernel. Not in the test manifest: it extracts the v4.177.1
// tag with `git archive` into a temp directory and imports AxonaManager from
// there, as interop_refresh_41771.mjs does.
//
//   A  both roots are 4.177.1, the reader is this branch
//   B  both roots are this branch, the reader is 4.177.1
// The scene is fence_reader_catch_up's: W stamps 1 and 3, L stamps 2 later,
// the reader reads L, goes away, the roots merge, it returns under W.
// In-memory managers on one fabric. It is NOT fleet evidence.
// Run: node test/interop_catch_up_41771.mjs
// =====================================================================
import { execFileSync } from 'node:child_process';
import { mkdtempSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { splitScene, freshId, idHex } from './lib/mergeFixture.mjs';
import { AxonaManager as New } from '../src/pubsub/AxonaManager.js';
import { CATCHUP_WAIT_MS, CATCHUP_MAX_ATTEMPTS } from '../src/pubsub/constants.js';

const here = dirname(fileURLToPath(import.meta.url));
const repo = join(here, '..');
const dir = mkdtempSync(join(tmpdir(), 'axona-41771-'));
execFileSync('bash', ['-c', `git -C "${repo}" archive v4.177.1 src test/lib package.json | tar -x -C "${dir}"`]);
symlinkSync(join(repo, 'node_modules'), join(dir, 'node_modules'));
const { AxonaManager: Old } = await import(pathToFileURL(join(dir, 'src/pubsub/AxonaManager.js')).href);
const { sealTestDht: oldSeal } = await import(pathToFileURL(join(dir, 'test/lib/testCapability.mjs')).href);
const { KERNEL_VERSION: oldVer } = await import(pathToFileURL(join(dir, 'src/transport/handshake.js')).href);

let passed = 0, failed = 0;
const check = (label, ok, x = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + x}`); ok ? passed++ : failed++; };
console.log(`interop_catch_up_41771: reader catch-up against kernel ${oldVer} extracted from v4.177.1`);
const TL = { topicLifetime: true };
const OLD = { Manager: Old, seal: oldSeal, ...TL };
const farId = async (S) => { for (;;) { const id = await freshId(); if ((id ^ S.Lt.topicId) > (S.lId ^ S.Lt.topicId) && (id ^ S.Lt.topicId) > (S.wId ^ S.Lt.topicId)) return id; } };

async function scene(name, rootOpts, readerOpts) {
  const S = await splitScene(name, { wOpts: { ...rootOpts }, lOpts: { ...rootOpts } });
  const topic = S.Lt.topicId;
  const x1 = await S.stamp(S.W, 1), x3 = await S.stamp(S.W, 3), x2 = await S.stamp(S.Ln, 2);
  const R = S.fab.addNode(await farId(S), { ...readerOpts });
  const rows = []; R.am.onPubsubDelivery((t, json, msgId) => rows.push(msgId));
  R.am._upstream.set(topic, [idHex(S.lId)]); R.am._lastSeenTsByTopic.set(topic, 0);
  R.am.pubsubSubscribe(topic); await S.fab.settle();
  const numberAtL = R.am._lastSeenTsByTopic.get(topic);
  R.alive = false; await S.trigger(); S.Ln.alive = false; R.alive = true; R.am._upstream.delete(topic);
  const frames = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' || j.type === 'pubsub:deliver') frames.push(j); return j; };
  await R.am._sendSubscribe(topic); await S.fab.settle();
  const of = (id) => rows.filter((m) => m === id).length;
  return { S, R, topic, x1, x2, x3, rows, numberAtL, frames, of };
}

{ // A — a 4.177.1 server, an r14 reader
  console.log('\n— A: both roots 4.177.1, the reader this branch');
  const { S, R, topic, x1, x2, x3, numberAtL, frames, of } = await scene('interop-catch-up-A', OLD, { ...TL, catchUpDelayMs: [0, 0] });
  check('the roots are 4.177.1 managers; the reader is this branch\'s', S.W.am instanceof Old && S.Ln.am instanceof Old && R.am instanceof New && oldVer === '4.177.1', String(oldVer));
  check('(setup) the 4.177.1 roots merged; the reader is back under W with L\'s number; a catch-up is open', S.logs(S.W, 'merge-complete').length === 1 && !!R.am._catchUp.get(topic) && of(x1) === 0 && of(x3) === 0, JSON.stringify({ mc: S.logs(S.W, 'merge-complete').length, cu: !!R.am._catchUp.get(topic) }));
  for (let i = 0; i < CATCHUP_MAX_ATTEMPTS * 2 + 2; i++) { R.am._catchUpTick(S.fab.clock); await S.fab.settle(); S.fab.clock += CATCHUP_WAIT_MS * 16; }
  const asks = frames.filter((j) => j.type === 'pubsub:sub' && typeof j.payload?.snap === 'string');
  const numbered = frames.filter((j) => j.type === 'pubsub:deliver' && j.payload?.snap);
  check('the reader asked ONCE, with since 0 and a snapshot id', asks.length === 1 && asks[0].payload.since === 0, String(asks.length));
  check('the 4.177.1 server took it as an ordinary SUB from zero: it sent NO numbered frame', numbered.length === 0, String(numbered.length));
  check('so the reader DID receive 1 and 3, once each at the application, and not 2 again', of(x1) === 1 && of(x3) === 1 && of(x2) === 1, JSON.stringify({ n1: of(x1), n3: of(x3), n2: of(x2) }));
  const warns = R.logs.filter((l) => l.ev === 'pubsub:reader-catch-up-incomplete');
  check('it cannot KNOW it has everything, and says so once: one warn naming the unnumbered server, counted failed', warns.length === 1 && warns[0].ctx.why === 'server-unnumbered' && R.am._catchUpStats.failed === 1 && R.am._catchUpStats.completed === 0, JSON.stringify(warns.map((w) => w.ctx)));
  check('and it does NOT ask again: the catch-up is closed, the number as 4.177.1 leaves it', !R.am._catchUp.has(topic) && R.am._lastSeenTsByTopic.get(topic) === numberAtL);
  const n0 = frames.length;
  for (let i = 0; i < 3; i++) { await R.am._sendSubscribe(topic); await S.fab.settle(); R.am._catchUpTick(S.fab.clock); await S.fab.settle(); S.fab.clock += CATCHUP_WAIT_MS; }
  const later = frames.slice(n0);
  check('three renewals later: no snapshot asked, every SUB at its own number, no body sent again', later.filter((j) => j.type === 'pubsub:sub').every((j) => !('snap' in j.payload) && j.payload.since === numberAtL) && later.filter((j) => j.type === 'pubsub:deliver').every((j) => (j.payload.msgs || []).filter((m) => !m.del).length === 0), JSON.stringify(later.map((j) => [j.type, j.payload.since, (j.payload.msgs || []).length])));
}

{ // B — an r14 server, a 4.177.1 reader
  console.log('\n— B: both roots this branch, the reader 4.177.1');
  const { S, R, topic, x1, x3, numberAtL, frames, of } = await scene('interop-catch-up-B', TL, OLD);
  check('the roots are this branch\'s; the reader is a 4.177.1 manager', S.W.am instanceof New && R.am instanceof Old);
  check('the 4.177.1 reader asks for no snapshot; the r14 server sends it no numbered frame', frames.filter((j) => j.type === 'pubsub:sub').every((j) => !('snap' in j.payload)) && frames.filter((j) => j.type === 'pubsub:deliver').every((j) => !('snap' in j.payload)), JSON.stringify(frames.map((j) => Object.keys(j.payload))));
  check('it is where 4.177.1 leaves it: 1 and 3, below its number, do not arrive', of(x1) === 0 && of(x3) === 0 && R.am._lastSeenTsByTopic.get(topic) === numberAtL);
  check('the r14 server cut no snapshot and deferred none', !S.wRole.snapWin && S.logs(S.W, 'snapshot-deferred').length === 0);
}

{ // C — r18: a relay-only child on this branch under 4.177.1 roots
  console.log('\n— C: 4.177.1 roots, a relay-only child of this branch');
  const S = await splitScene('interop-catch-up-C', { wOpts: { ...OLD }, lOpts: { ...OLD, maxDirect: 2 } });
  const topic = S.Lt.topicId;
  await S.stamp(S.W, 1); await S.stamp(S.Ln, 2);
  const nodes = []; for (let i = 0; i < 4; i++) nodes.push(S.fab.addNode(await farId(S), { ...TL, catchUpDelayMs: [0, 0] }));
  for (const n of nodes) { n.am._upstream.set(topic, [idHex(S.lId)]); n.am._lastSeenTsByTopic.set(topic, 0); n.am.pubsubSubscribe(topic); await S.fab.settle(); }
  const C = nodes.find((n) => n.am.axonRoles.get(topic) && !n.am.axonRoles.get(topic).isRoot);
  check('(setup) the 4.177.1 root L promoted a child C of this branch', !!C && S.Ln.am instanceof Old && C.am instanceof New);
  if (C) {
    C.am.mySubscriptions.delete(topic);
    for (const n of nodes) if (n !== C) n.alive = false;
    await S.trigger();
    check('(setup) merged; C was prompted to revalidate', S.lRole.isRoot === false && !!C.am._revalidate.get(topic), JSON.stringify({ rv: !!C.am._revalidate.get(topic) }));
    let asks = 0, answers = 0;
    S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.revalidate) asks++; if (j.type === 'pubsub:deliver' && j.meta?.targetId === C.id && j.payload?.attach) answers++; return j; };
    for (let i = 0; i < CATCHUP_MAX_ATTEMPTS * 2 + 4; i++) { C.am._catchUpTick(S.fab.clock); await S.fab.settle(); S.fab.clock += CATCHUP_WAIT_MS * 16; }
    S.fab.tap = null;
    const warns = C.logs.filter((l) => l.ev === 'pubsub:relay-revalidate-failed');
    check(`a 4.177.1 parent does not answer a revalidation: ${CATCHUP_MAX_ATTEMPTS} asks, 0 nonce-bearing answers`, asks === CATCHUP_MAX_ATTEMPTS && answers === 0, JSON.stringify({ asks, answers }));
    check('the relay STOPS and says so once; its attachment is as 4.177.1 leaves it', warns.length === 1 && !C.am._revalidate.has(topic) && C.am._attach.get(topic).gen.root === idHex(S.lId), JSON.stringify({ warns: warns.length }));
  }
}

console.log(`\ninterop_catch_up_41771: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
