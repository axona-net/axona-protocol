#!/usr/bin/env node
// =====================================================================
// fence_merge_stage_promote_before_close.mjs — A STAGED WINNER TAKES THE
// ROOT BEFORE IT CLOSES THE ROUND (David 2026-12-29: "ship the 4.177.0
// defect as its own fix"; Orion b29d1519, Aster 4f0c0e47).
//
// MERGE_CLOSED tells the loser L its export is safe at the winner W and L
// may let go. On 4.177.0 a role-less W that staged the round (3b) routed
// MERGE_CLOSED first and promoted itself afterwards; a refused promotion
// only logged. L then let its export go while NEITHER node was root.
//
//   A  W is promoted BEFORE it completes and closes; the close carries the
//      epoch the round was validated at, so L accepts it (promotion raises
//      W's epoch, and L checks the close against the epoch it handed to);
//   B  a refused promotion: NO close; L's completion stays open and its
//      export stays held, so the lease-end path can restore L.
//
// Run: node test/fence_merge_stage_promote_before_close.mjs
// =====================================================================
import { realTopic, Fabric, freshId, idHex, author } from './lib/mergeFixture.mjs';
import { buildEnvelope } from '../src/pubsub/envelope.js';
import { ROOT_VERIFY_FIRST_MS, T as PT } from '../src/pubsub/constants.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const evs = (n) => n.logs.map((l) => l.ev.replace('pubsub:', ''));
const closedSent = (n) => n.routed.filter((r) => r.type === PT.MERGE_CLOSED);

console.log('fence_merge_stage_promote_before_close: a staged winner takes the root before it closes');

// A role-less closer node W and a root L (3b): W stages, then takes the root.
async function stagedScene(name) {
  const Lt = await realTopic(name);
  const fab = new Fabric();
  const a = await freshId(), b = await freshId();
  const [wId, lId] = ((a ^ Lt.topicId) < (b ^ Lt.topicId)) ? [a, b] : [b, a];
  const W = fab.addNode(wId, { cutover: true }); const L = fab.addNode(lId, { cutover: true });
  W.am._announceRoot = () => {}; L.am._announceRoot = () => {};
  L.am.dht.lookup = async () => ({ path: [idHex(lId), idHex(wId)], hops: 1, time: 1, found: false });
  const lRole = L.rc.become(Lt.topicId, 'sub-terminal');
  const meta = (n) => ({ targetId: n.id, isTerminal: true, hopCount: 2, fromId: idHex(Lt.publisher) });
  const stamp = async (n, k) => {
    fab.clock += 10;
    const env = await buildEnvelope({ topic: Lt.desc, message: { k }, seq: k, identity: author, ts: fab.clock });
    await n.handlers.get('pubsub:pub')({ topicId: idHex(Lt.topicId), json: JSON.stringify(env) }, meta(n));
    await fab.settle();
    return env.msgId;
  };
  const trigger = async () => {
    lRole.formedAt = fab.clock - ROOT_VERIFY_FIRST_MS - 1; lRole.lastVerify = 0;
    L.am._verifyRoots(fab.clock);
    for (let i = 0; i < 6; i++) await new Promise((r) => setImmediate(r));
    await fab.settle();
  };
  return { Lt, fab, W, L, lRole, stamp, trigger, wr: () => W.am.axonRoles.get(Lt.topicId) };
}

{ // A — a staged W: root first, then the close, at the round's epoch
  const S = await stagedScene('complete-commit-a');
  const ids = [await S.stamp(S.L, 1), await S.stamp(S.L, 2)];
  await S.trigger();
  const w = S.wr(), e = evs(S.W), sent = closedSent(S.W);
  check('A W took the root with L\'s bodies; L demoted', !!w?.isRoot && ids.every((id) => w.cacheIds.has(id)) && S.lRole.isRoot === false);
  check('A W was promoted BEFORE it completed and closed', e.indexOf('merge-stage-promoted') >= 0 && e.indexOf('merge-stage-promoted') < e.indexOf('merge-complete'), JSON.stringify(e.filter((x) => /merge-(stage|complete)/.test(x))));
  check('A one close, and L accepted it (its record closed, nothing completing)', sent.length === 1 && evs(S.L).includes('merge-closed') && !S.lRole.merge?.completing && !evs(S.L).includes('merge-stale'), JSON.stringify({ sent: sent.length, l: evs(S.L).filter((x) => /merge-(closed|stale)/.test(x)) }));
  check('A the close carries the epoch the round was validated at, below W\'s root epoch', sent.length === 1 && (sent[0].payload.winnerEpoch | 0) < (w.epoch | 0), JSON.stringify({ closed: sent[0]?.payload?.winnerEpoch, epoch: w?.epoch }));
}
{ // B — the promotion is refused: no close; L keeps what it exported
  const S = await stagedScene('complete-commit-b');
  const ids = [await S.stamp(S.L, 1), await S.stamp(S.L, 2)];
  const set0 = S.W.rc._set.bind(S.W.rc);
  S.W.rc._set = (role, isRoot, why, ctx) => (why === 'staging-complete' ? { committed: false } : set0(role, isRoot, why, ctx));
  await S.trigger();
  const w = S.wr();
  check('B the promotion was refused: W is not root', !w?.isRoot);
  check('B NO close was sent', closedSent(S.W).length === 0, String(closedSent(S.W).length));
  check('B L did not close: its completion is still open and its export is still held', !evs(S.L).includes('merge-closed') && ids.every((id) => S.lRole.cacheIds.has(id)) && (!!S.lRole.merge?.completing || ids.every((id) => S.lRole.merge?.pins?.has(id) || S.lRole.merge?.custody?.has(id))), JSON.stringify({ completing: !!S.lRole.merge?.completing, pins: S.lRole.merge?.pins?.size, custody: S.lRole.merge?.custody?.size }));
}

console.log(`\nfence_merge_stage_promote_before_close: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
