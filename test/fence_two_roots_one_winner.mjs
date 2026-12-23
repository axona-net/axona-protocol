#!/usr/bin/env node
// =====================================================================
// fence_two_roots_one_winner.mjs — Two Roots, One Winner (
// axona-docs architecture/Two-Roots-One-Winner; David 2026-12-23 "Let's do
// Aster's full proposal"; Aster 3b5f18d7, Orion 6ec78fcd).
//
// #council, 2026-12-22: a relay host's wifi dropped. The root A (closest,
// epoch 5) met B (second closest, promoted during the outage, epoch 6). A
// yielded to B on epoch. B, which had named A from a verify walk with no
// epoch, offered itself to A on distance. A stepped down, and one second
// later accepted B's offer through the stage path: A, B, A. Twice.
//   [R] the incident, as it ran on 4.175.0, now ONE transfer and no reversal
//       however often B verifies inside the hold.
//   [S] the stage path honours the step-down hold: an offer from the winner
//       inside the hold, and one from a third node, are declined with the
//       claim held toward.
//   [K] unknown then known: B ranks A with the epoch A told it, not on
//       distance; no second offer.
//   [O] the other offer order (A learns of B first): the same end.
//   [X] a crossed offer left open at B is voided when A yields.
//   [P] placement after stability: one full hold later B may offer the root
//       to the closer A, and A accepts; with the hold kept alive by B's
//       beacons, A still accepts B (and only B).
//   [C] control: closer-born is intact. A closer node with no role and no
//       hold still takes the root on the first offer.
//   [F] r3, r4: after the election a write at the closer node reaches the root;
//       a yield is held; asymmetric beacon loss never leaves no root.
//   [H] r4: the last empty root gives up only to a successor that accepted.
//   [W] a write and a delete arriving at the node that yielded reach the root.
//   [D] a real departure of the winner: held out one hold, never longer.
//   [T] the stall clock: a bound round with no validated forward progress for
//       MERGE_IDLE_MS ends there, not at the 194.5 s outer bound; a duplicate
//       cursor is not progress; the retry backs off and takes a fresh round id;
//       a deferred or a moving round is left alone.
// Run: node test/fence_two_roots_one_winner.mjs
// =====================================================================
import { splitScene, idHex, author } from './lib/mergeFixture.mjs';
import { buildEnvelope } from '../src/pubsub/envelope.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
console.log('fence_two_roots_one_winner: two roots meet, one transfer, no reversal');

const CUT = { cutover: true };
const HOLD = 300_000;
// A is the fixture's W (closer to the topic); B is its L (farther).
async function scene(name, { aEpoch = 5, bEpoch = 6 } = {}) {
  const S = await splitScene(name, { wOpts: CUT, lOpts: CUT });
  S.wRole.epoch = aEpoch; S.lRole.epoch = bEpoch;
  S.ids = [await S.stamp(S.W, 1), await S.stamp(S.W, 2), await S.stamp(S.W, 3)];
  await S.stamp(S.Ln, 1); await S.stamp(S.Ln, 2);          // B holds custody too, as it did
  S.A = S.W; S.B = S.Ln; S.aHex = idHex(S.wId).toLowerCase(); S.bHex = idHex(S.lId).toLowerCase();
  S.aRole = () => S.A.am.axonRoles.get(S.Lt.topicId); S.bRole = () => S.B.am.axonRoles.get(S.Lt.topicId);
  S.rows = (n, ev) => S.logs(n, ev);
  // The fixture runs no maintenance tick while its manual clock jumps minutes, so a node's
  // obligations read as overdue and it calls itself saturated. That is the fixture, not the scene.
  S.A.am.saturated = () => false; S.B.am.saturated = () => false;
  S.transfers = () => S.rows(S.A, 'merge-step5').length + S.rows(S.B, 'merge-step5').length;
  S.verifyB = async (advanceMs = 0) => { S.fab.clock += advanceMs; await S.trigger(); };
  return S;
}

console.log('\n[R] the incident');
{
  const S = await scene('trow-incident');
  await S.verifyB();
  const first = { aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, transfers: S.transfers(), bOffers: S.rows(S.B, 'merge-offer').map((l) => l.ctx.winnerEpoch), aLoses: S.rows(S.A, 'merge-offer-loses').length, bRefused: S.rows(S.B, 'merge-refused').map((l) => l.ctx.why) };
  check('R1 A (closer, epoch 5) and B (farther, epoch 6) meet through B\'s verify walk: B offers on distance with winnerEpoch 0, A answers outranked and offers to B, A steps down to B. One transfer; B is root; every body is at B',
    first.aRoot === false && first.bRoot === true && first.transfers === 1 && first.bOffers.join() === '0' && first.aLoses === 1 && first.bRefused.join() === 'outranked' && S.ids.every((id) => S.bRole().cacheIds.has(id)), JSON.stringify(first));
  for (const dt of [1_000, 44_000, 120_000, 130_000]) await S.verifyB(dt);   // B verifies again 1 s later, and three more times inside the 300 s hold
  const later = { aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, transfers: S.transfers(), bOffers: S.rows(S.B, 'merge-offer').length, staged: S.rows(S.A, 'merge-stage-start').length, unsettled: S.rows(S.B, 'merge-candidate-unsettled').length, aEpoch: S.aRole().epoch };
  check('R2 B verifies again 1 s later and three more times inside the hold: NO second transfer (4.175.0: A staged and took the root back at once, epoch 7). B makes no further offer, says once that the candidate is unsettled; A never stages and stays at epoch 5',
    later.aRoot === false && later.bRoot === true && later.transfers === 1 && later.bOffers === 1 && later.staged === 0 && later.unsettled === 1 && later.aEpoch === 5, JSON.stringify(later));
}

{
  // The records outlive an unrelated offer: B nominates and offers to a THIRD node in between.
  const S = await scene('trow-records-kept');
  await S.verifyB();
  const third = idHex(S.wId ^ 1n).toLowerCase();                   // closer than B; it does not exist, so the offer just goes out
  S.fab.clock += 5_000;
  S.B.am._mergeCandidate(S.Lt.topicId, third, null, 'verify-closer');
  await S.fab.settle();
  const sentTo = (hex) => S.B.routed.filter((j) => j.type === 'pubsub:mergeoffer' && idHex(j.target).toLowerCase() === hex).length;   // by full target id: the two share a prefix
  const offeredThird = sentTo(third);
  S.bRole().merge.candidate = null;
  for (const [c, m] of [...S.bRole().sync.openMerges]) if (m.state === 'offered') S.bRole().sync.openMerges.delete(c);
  await S.verifyB(5_000);
  const r = { offeredThird, toA: sentTo(S.aHex), yielded: S.bRole().merge.yielded.has(S.aHex), aRoot: S.aRole().isRoot, transfers: S.transfers() };
  check('R3 between two verifies B offers to a THIRD node: what B recorded about A (it yielded 10 s ago) is kept, and the next verify still makes no offer to A. One transfer',
    r.offeredThird === 1 && r.toA === 1 && r.yielded === true && r.aRoot === false && r.transfers === 1, JSON.stringify(r));
}

console.log('\n[S] the stage path honours the step-down hold');
{
  const S = await scene('trow-stage-hold');
  await S.verifyB();
  // An offer from B that crosses A's step-down, as a 4.175.0 B sends it: B's own guard is bypassed here.
  S.bRole().merge.yielded.clear(); S.bRole().merge.claims.clear();
  S.bRole().merge.candidate = { id: S.aHex, epoch: 0, source: 'test', at: S.fab.clock };
  S.fab.clock += 1000;
  const sent = S.B.am._mergeOffer(S.Lt.topicId, S.bRole());
  await S.fab.settle();
  const held = S.rows(S.A, 'merge-stage-held');
  const answer = S.A.routed.filter((j) => j.type === 'pubsub:replayack' && j.payload?.held === 1).at(-1)?.payload;
  const bSaw = S.rows(S.B, 'merge-refused').at(-1)?.ctx;
  check('S1 one second after stepping down, A receives B\'s offer of the root: it does NOT stage. It declines not-root, marked held, naming the claim it holds toward (B, epoch 6) and the round id; B records that A is holding and that A is no root',
    sent === true && held.length === 1 && S.aRole().isRoot === false && !S.aRole().staging && S.rows(S.A, 'merge-stage-start').length === 0
      && answer?.disposition === 'not-root' && answer.claim?.id === S.bHex && answer.claim?.epoch === 6 && typeof answer.corr === 'string'
      && bSaw?.why === 'not-root' && bSaw?.held === true && S.bRole().merge.yielded.has(S.aHex) && S.bRole().merge.claims.get(S.aHex)?.root === false,
    JSON.stringify({ sent, held: held.length, aRoot: S.aRole().isRoot, answer, bSaw }));
  // A third node, closer than nobody in particular, offers A the root while A holds toward B.
  const third = idHex(S.lId ^ 1n).toLowerCase();                // a third node, farther from the topic than A
  const before = S.A.routed.length;
  const handled = S.A.am._stageOffer(S.Lt.topicId, S.aRole(), third, { topicId: idHex(S.Lt.topicId), corr: 'c'.repeat(32), loser: third, loserEpoch: 9, count: 4, hw: 1, handoff: 1, timing: S.A.am._mergeTiming() });
  const ans3 = S.A.routed.slice(before).find((j) => j.type === 'pubsub:replayack')?.payload;
  check('S2 a THIRD node offers A the root inside the hold: declined the same way, still naming B as the claim held toward; A does not stage',
    handled === true && ans3?.disposition === 'not-root' && ans3.held === 1 && ans3.claim?.id === S.bHex && !S.aRole().staging && S.aRole().isRoot === false, JSON.stringify({ handled, ans3 }));
}

console.log('\n[K] unknown, then known');
{
  const S = await scene('trow-known');
  // A's own offer never reaches B, so A stays root and the question stays open: what does B do at its next verify?
  S.fab.tap = (j) => (j.type === 'pubsub:mergeoffer' && j.payload?.loser?.toLowerCase() === S.aHex ? null : j);
  await S.verifyB();
  const learnt = S.bRole().merge.claims.get(S.aHex);
  await S.verifyB(46_000);
  const k = { learnt, aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, bOffers: S.rows(S.B, 'merge-offer').length, loses: S.rows(S.B, 'merge-candidate-loses').map((l) => [l.ctx.epoch, l.ctx.myEpoch, l.ctx.source]) };
  check('K1 B names A from a verify walk with no epoch and offers; A answers outranked. B KEEPS what A said (root, epoch 5). At B\'s next verify the same walk names A again with no epoch: B ranks it at epoch 5 against its own 6, the candidate loses, and B offers nothing. One rule on both ends',
    k.learnt?.root === true && k.learnt?.epoch === 5 && k.bOffers === 1 && k.loses.length === 1 && k.loses[0].join() === '5,6,verify-closer' && k.aRoot === true && k.bRoot === true, JSON.stringify(k));
}

console.log('\n[O] the other order');
{
  const S = await scene('trow-order');
  S.A.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon');       // A learns of B first, with B's epoch
  await S.fab.settle();
  await S.verifyB(1000); await S.verifyB(60_000);
  const o = { aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, transfers: S.transfers(), bOffers: S.rows(S.B, 'merge-offer').length, staged: S.rows(S.A, 'merge-stage-start').length };
  check('O1 A hears of B first (a beacon carrying epoch 6) and offers: A steps down to B in one transfer. B\'s verifies afterwards offer nothing and A never stages',
    o.aRoot === false && o.bRoot === true && o.transfers === 1 && o.bOffers === 0 && o.staged === 0 && S.ids.every((id) => S.bRole().cacheIds.has(id)), JSON.stringify(o));
}

console.log('\n[X] a crossed offer is voided at the role change');
{
  const S = await scene('trow-crossed');
  // B's offer to A stays OPEN: A's outranked answer is lost on the wire.
  S.fab.tap = (j) => (j.type === 'pubsub:replayack' && j.payload?.disposition === 'outranked' ? null : j);
  await S.verifyB();
  const x = { aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, transfers: S.transfers(), open: [...S.bRole().sync.openMerges.values()].filter((m) => m.winner === S.aHex && m.state === 'offered').length, voided: S.rows(S.B, 'merge-offer-void').map((l) => l.ctx.why) };
  // The answer B never got arrives late, after A has yielded: it must find no round to act on.
  const corr = S.rows(S.B, 'merge-offer')[0].ctx.corr;
  const staleBefore = S.rows(S.B, 'merge-stale').length;
  const full = S.B.routed.find((j) => j.type === 'pubsub:mergeoffer')?.payload;
  await S.B.handlers.get('pubsub:replayack')({ topicId: full.topicId, corr: full.corr, winner: S.aHex, winnerEpoch: 5, loser: S.bHex, loserEpoch: 6, disposition: 'outranked' }, { targetId: S.lId, isTerminal: true, hopCount: 1, fromId: S.aHex });
  check('X1 B\'s offer to A is still open when A yields to B (A\'s answer was lost): the merge completes, B is root, and B VOIDS its own open offer to A (logged merge-offer-void, loser-yielded). The lost answer arriving late is stale and changes nothing',
    x.aRoot === false && x.bRoot === true && x.transfers === 1 && x.open === 0 && x.voided.join() === 'loser-yielded' && S.rows(S.B, 'merge-stale').length === staleBefore + 1 && S.bRole().isRoot === true && typeof corr === 'string',
    JSON.stringify({ ...x, stale: S.rows(S.B, 'merge-stale').length - staleBefore }));
}

console.log('\n[P] placement after stability');
{
  const S = await scene('trow-placement');
  await S.verifyB();
  await S.verifyB(HOLD - 2_000);                                   // still inside the hold
  const inside = { transfers: S.transfers(), bOffers: S.rows(S.B, 'merge-offer').length, aRoot: S.aRole().isRoot };
  await S.verifyB(4_000);                                          // one full hold has passed since A stepped down
  const after = { aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, transfers: S.transfers(), staged: S.rows(S.A, 'merge-stage-start').length, aEpoch: S.aRole().epoch, bodies: S.ids.every((id) => S.aRole().cacheIds.has(id)) };
  check('P1 inside the hold nothing moves. One full hold (300 s) after A stepped down, B\'s verify may offer the settled root to the closer A, and A accepts: ONE more transfer, a placement, A root at epoch 7 with every body',
    inside.transfers === 1 && inside.bOffers === 1 && inside.aRoot === false && after.aRoot === true && after.bRoot === false && after.transfers === 2 && after.staged === 1 && after.aEpoch === 7 && after.bodies, JSON.stringify({ inside, after }));

  const T2 = await scene('trow-placement-live-hold');
  await T2.verifyB();
  const stepAt = T2.fab.clock;
  const keepAlive = () => { const h = T2.A.am._stepDownHold.get(T2.Lt.topicId); if (h) h.at = T2.fab.clock; const aw = T2.aRole().merge.acceptedWinner; if (aw) { aw.at = T2.fab.clock; aw.exp = T2.fab.clock + HOLD; } };   // what B's beacons do at A
  for (let i = 0; i < 4; i++) { T2.fab.clock += 100_000; keepAlive(); }
  const holdStill = !!T2.A.rc.holdFor(T2.Lt.topicId);
  const third = idHex(T2.lId ^ 1n).toLowerCase();
  const b0 = T2.A.routed.length;
  T2.A.am._stageOffer(T2.Lt.topicId, T2.aRole(), third, { topicId: idHex(T2.Lt.topicId), corr: 'd'.repeat(32), loser: third, loserEpoch: 9, count: 4, hw: 1, handoff: 1, timing: T2.A.am._mergeTiming() });
  const thirdAns = T2.A.routed.slice(b0).find((j) => j.type === 'pubsub:replayack')?.payload;
  await T2.verifyB(1000); keepAlive();
  const live = { holdStill, sinceMs: T2.fab.clock - stepAt, thirdHeld: thirdAns?.held === 1 && thirdAns?.claim?.id === T2.bHex, aRoot: T2.aRole().isRoot, bRoot: T2.bRole().isRoot, transfers: T2.transfers() };
  check('P2 the hold is kept ALIVE by B\'s beacons for 400 s. A third node\'s offer is still declined (A holds toward B). B\'s own offer, more than a full hold after the step-down, is accepted: the winner may hand a settled root back; nobody else may take it',
    live.holdStill === true && live.sinceMs >= HOLD && live.thirdHeld === true && live.aRoot === true && live.bRoot === false && live.transfers === 2, JSON.stringify(live));
}

console.log('\n[C] control: closer-born is intact');
{
  const S = await splitScene('trow-closer-born', { wOpts: CUT, lOpts: CUT });
  const ids = [await S.stamp(S.Ln, 1), await S.stamp(S.Ln, 2)];
  S.W.am.axonRoles.delete(S.Lt.topicId);                         // the closer node holds NO role and no hold: it was just born
  await S.trigger();
  const w = S.W.am.axonRoles.get(S.Lt.topicId), l = S.Ln.am.axonRoles.get(S.Lt.topicId);
  check('C1 a closer node with no role and no hold is offered the root by the holder on first contact and takes it: staged, promoted, every body moved, one transfer. Nothing here delays an ordinary closer-born hand-off',
    w?.isRoot === true && l?.isRoot === false && S.logs(S.W, 'merge-stage-start').length === 1 && S.logs(S.W, 'merge-stage-held').length === 0 && S.logs(S.Ln, 'merge-candidate-unsettled').length === 0 && ids.every((id) => w.cacheIds.has(id)),
    JSON.stringify({ w: w?.isRoot, l: l?.isRoot, staged: S.logs(S.W, 'merge-stage-start').length }));
}

console.log('\n[B] beacons and the direct step-down (r2; Aster c9ba1ea0 #1)');
let bseq = 0;
const beacon = (S, to, from, epoch) => to.am._onRootBeacon({ root: idHex(from.id), topics: [idHex(S.Lt.topicId)], epochs: [epoch], beaconId: `b-${++bseq}-${S.fab.clock}`, layer: 0 }, { targetId: to.id, isTerminal: false, hopCount: 1, fromId: idHex(from.id) });
async function beaconScene(name, { aBody = false, bBody = false, aDel = false, order = 'ab' } = {}) {
  const S = await splitScene(name, { wOpts: CUT, lOpts: CUT });
  S.wRole.epoch = 5; S.lRole.epoch = 6;
  S.A = S.W; S.B = S.Ln; S.aHex = idHex(S.wId).toLowerCase(); S.bHex = idHex(S.lId).toLowerCase();
  S.A.am.saturated = () => false; S.B.am.saturated = () => false;
  S.aRole = () => S.A.am.axonRoles.get(S.Lt.topicId); S.bRole = () => S.B.am.axonRoles.get(S.Lt.topicId);
  S.rows = (n, ev) => S.logs(n, ev);
  if (aBody) await S.stamp(S.A, 1);
  if (bBody) await S.stamp(S.B, 2);
  if (aDel) { const id = await S.stamp(S.A, 3); await S.kill(S.A, id, 1); }          // A holds only a tombstone
  const send = { a: () => beacon(S, S.A, S.B, 6), b: () => beacon(S, S.B, S.A, 5) };  // a: A hears B's beacon; b: B hears A's
  for (const k of order === 'ab' ? ['a', 'b'] : ['b', 'a']) send[k]();
  await S.fab.settle();
  const up = (n) => (n.am._upstream.get(S.Lt.topicId) || [])[0] || null;
  S.snap = () => ({ aRoot: S.aRole()?.isRoot === true, bRoot: S.bRole()?.isRoot === true, aUp: up(S.A) === S.bHex, bUp: up(S.B), aEpoch: S.aRole()?.epoch, staged: S.rows(S.A, 'merge-stage-start').length });
  S.first = S.snap();
  S.fab.clock += 1000; await S.trigger();                                            // B verifies one second later
  S.after = S.snap();
  S.oneRootB = (s) => s.aRoot === false && s.bRoot === true && s.aUp === true && s.bUp === null && s.aEpoch === 5 && s.staged === 0;
  return S;
}
{
  const res = {};
  for (const order of ['ab', 'ba']) for (const [k, o] of [['empty', {}], ['bOnly', { bBody: true }], ['aOnly', { aBody: true }], ['both', { aBody: true, bBody: true }], ['aTomb', { aDel: true }]]) {
    const S = await beaconScene(`trow-b-${k}-${order}`, { ...o, order });
    res[`${k}-${order}`] = { ok: S.oneRootB(S.first) && S.oneRootB(S.after), first: S.first, after: S.after, round: S.rows(S.A, 'merge-step5').length, hold: S.A.am._stepDownHold.get(S.Lt.topicId)?.to === S.bHex, aw: S.aRole()?.merge?.acceptedWinner?.epoch ?? null };
  }
  const bad = Object.entries(res).filter(([, v]) => !v.ok);
  check('B1 A (closer, epoch 5) and B (farther, epoch 6) hear each other\'s BEACONS, in either order, with no custody, B only, A only, both, or A holding only a tombstone: ten scenes. Each ends with ONE root, B; A\'s upstream is B and B has none (4.175.0, empty custody: both stepped down, upstream A to B and B to A, no root); B\'s verify one second later moves nothing and A never stages',
    bad.length === 0 && Object.keys(res).length === 10, JSON.stringify(Object.fromEntries(bad)));
  check('B2 custody decides NOTHING (r4): in all ten scenes A yields through ONE round, with a body, a tombstone or nothing at all to hand over, and stays root until that round\'s last step. Each yield is held the same: a hold toward B though B is farther, and the accepted-winner record at epoch 6',
    Object.values(res).every((v) => v.round === 1 && v.hold === true && v.aw === 6), JSON.stringify(Object.fromEntries(Object.entries(res).map(([k, v]) => [k, [v.round, v.hold, v.aw]]))));
}
{
  // One-sided custody, and B has forgotten what it heard (a restart, or a 4.175.0 B): B offers the root back on distance.
  const S = await beaconScene('trow-b-reverse', { bBody: true });
  S.bRole().merge.claims.clear(); S.bRole().merge.yielded.clear(); S.bRole().merge.candidate = null;
  S.fab.clock += 1000; await S.trigger();
  const held = S.rows(S.A, 'merge-stage-held').at(-1)?.ctx;
  const r = { ...S.snap(), bOffers: S.rows(S.B, 'merge-offer').length, held, bSaw: S.rows(S.B, 'merge-refused').at(-1)?.ctx, bYielded: S.bRole().merge.yielded.has(S.aHex) };
  S.fab.clock += 1000; await S.trigger();
  check('B3 only B holds a body; A stepped down to it directly. B then loses what it heard and offers A the root on distance (4.175.0: A staged and was root again at epoch 7). A DECLINES: not-root, held, naming B at epoch 6. B records that A yielded and its next verify offers nothing. One root throughout',
    r.aRoot === false && r.bRoot === true && r.staged === 0 && r.bOffers === 1 && r.held?.to === S.bHex.slice(0, 10) && r.bSaw?.why === 'not-root' && r.bSaw?.held === true && r.bYielded === true && S.rows(S.B, 'merge-offer').length === 1 && S.oneRootB(S.snap()),
    JSON.stringify(r));
}
{
  // A stale beacon: A's epoch-5 beacon reaches B again long after A yielded, and B's reaches A.
  const S = await beaconScene('trow-b-stale', {});
  S.fab.clock += 20_000; beacon(S, S.B, S.A, 5); beacon(S, S.A, S.B, 6); await S.fab.settle();
  S.fab.clock += 1000; await S.trigger();
  check('B4 a STALE beacon: 20 s after A yielded, A\'s old epoch-5 beacon reaches B again. B ranks it below its own 6 and stays root; one root, no reciprocal upstream',
    S.oneRootB(S.snap()) && S.rows(S.B, 'merge-candidate-loses').every((l) => l.ctx.epoch === 5 && l.ctx.myEpoch === 6), JSON.stringify({ snap: S.snap(), loses: S.rows(S.B, 'merge-candidate-loses').map((l) => [l.ctx.epoch, l.ctx.source]) }));
}
{
  // Orion 13bfcfa2 #1: a root that has never merged keeps the offerer's epoch.
  const S = await scene('trow-fresh-claim');
  const before = S.aRole().merge;
  await S.A.handlers.get('pubsub:mergeoffer')({ topicId: idHex(S.Lt.topicId), corr: '9'.repeat(32), loser: S.bHex, loserEpoch: 6, count: 2, hw: 1, handoff: 1, timing: S.A.am._mergeTiming() }, { targetId: S.wId, isTerminal: true, hopCount: 1, fromId: S.bHex });
  const c = S.aRole().merge?.claims?.get(S.bHex);
  check('B5 a root that has NEVER merged (no merge state yet) receives an offer from a root that outranks it: the offerer\'s epoch is recorded (until r2 it was dropped in silence)',
    before === null && c?.root === true && c.epoch === 6, JSON.stringify({ before, c }));
}

console.log('\n[F] election and forwarding agree (r3; Aster 8ee9e5a6)');
{
  // #1: both hold a body, both hear the other's beacon. B wins. Then the first signed writes arrive at A, the closest node.
  const S = await beaconScene('trow-f-forward', { aBody: true, bBody: true });
  const subId = idHex(S.lId ^ 0xffffn).toLowerCase();
  await S.A.handlers.get('pubsub:sub')({ topicId: idHex(S.Lt.topicId), via: [], subscriberId: subId, since: 'all' }, { targetId: S.wId, isTerminal: true, hopCount: 2, fromId: subId, originId: subId });
  await S.fab.settle();
  const replayed = S.A.routed.filter((j) => j.type === 'pubsub:deliver' && idHex(j.target).toLowerCase() === subId).length;
  const got = [];
  for (const [k, dt] of [[20, 0], [21, 5_000], [22, 15_000]]) {      // about +1, +6 and +21 s after the election
    S.fab.clock += dt;
    const before = S.A.routed.filter((j) => j.type === 'pubsub:deliver' && idHex(j.target).toLowerCase() === subId).length;
    const id = await S.stamp(S.A, k);
    got.push({ atB: S.bRole().cacheIds.has(id), echoed: S.A.routed.filter((j) => j.type === 'pubsub:deliver' && idHex(j.target).toLowerCase() === subId).length > before });
  }
  const victim = [...S.bRole().cacheIds][0];
  await S.kill(S.A, victim, 1);
  const r = { got, killed: !S.bRole().cacheIds.has(victim), undeliverable: S.rows(S.A, 'undeliverable').length + S.rows(S.B, 'undeliverable').length, reentry: S.rows(S.A, 'hold-reentry').length, bRecord: S.B.am._rootBeacons.get(S.Lt.topicId)?.root === S.aHex, aSubOfB: [...S.bRole().subscribers.keys()].map((k) => String(k).toLowerCase()).includes(S.aHex), replayed, ...S.snap() };
  check('F1 after the election B is root while its beacon record STILL names the closer A. A subscriber attaches at A and is replayed the cache; three signed writes at A at about +1, +6 and +21 s are each stamped at B and echoed to that subscriber; a delete at A is applied at B. Nothing is undeliverable and nothing returns to A (until r3: B forwarded each write back to A, which held it; the three were in neither cache)',
    r.got.length === 3 && r.got.every((g) => g.atB && g.echoed) && r.killed && r.undeliverable === 0 && r.reentry === 0 && r.bRecord === true && r.aSubOfB && r.replayed >= 1 && S.oneRootB(S.snap()), JSON.stringify(r));
  // A delayed LOSING beacon from A, then a write: still B.
  S.fab.clock += 5_000; beacon(S, S.B, S.A, 5); await S.fab.settle();
  const idLate = await S.stamp(S.A, 30);
  const late = { atB: S.bRole().cacheIds.has(idLate), bRoot: S.bRole().isRoot, defer: S.B.am._liveCloserRoot(S.Lt.topicId, { requireReachable: false }) };
  // A GENUINE newer claim, through the real handlers (r4; Aster f63cd281 #3): A's hold is released, a bare write
  // promotes A at epoch 7, and A's epoch-7 beacon reaches B while B's record that A yielded is still fresh.
  S.fab.clock += 10_000;                                            // ten seconds on: B still remembers that A yielded
  S.A.am._stepDownHold.delete(S.Lt.topicId); S.aRole().merge.acceptedWinner = null;   // A's hold is released early, as a departure release does
  S.fab.tap = (j) => (j.dest === S.lId ? null : j);                  // the link from A to B is down while A promotes
  const idA = await S.stamp(S.A, 31);
  const split = { aRoot: S.aRole().isRoot, aEpoch: S.aRole().epoch, bRoot: S.bRole().isRoot };
  S.fab.tap = null;
  const idB = await S.stamp(S.B, 32);                                // a write lands at B while it is still root
  beacon(S, S.B, S.A, 7);
  const deferNewer = S.B.am._liveCloserRoot(S.Lt.topicId, { requireReachable: false });
  await S.fab.settle();
  const idAfter = await S.stamp(S.B, 33);                            // and one arrives at B after the hand-over
  const end = { aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, all: [idLate, idA, idB, idAfter].every((id) => S.aRole().cacheIds.has(id)), steps: S.rows(S.B, 'merge-step5').length, undeliverable: S.rows(S.A, 'undeliverable').length + S.rows(S.B, 'undeliverable').length };
  check('F2 a DELAYED losing beacon from A (epoch 5) rewrites B\'s record and changes nothing: the write is stamped at B and B does not defer. A GENUINE newer claim, through the real handlers: A\'s hold is released ten seconds on, a bare write promotes it at epoch 7, and its epoch-7 beacon reaches B. B defers to it again at once, though its record that A yielded is still fresh, and hands its custody over in one round: the write made at A, the one made at B before the hand-over and the one after are ALL in A\'s cache, and nothing is undeliverable',
    late.atB && late.bRoot && late.defer === null && S.bRole().merge.yielded.has(S.aHex) && split.aRoot === true && split.aEpoch === 7 && split.bRoot === true && deferNewer === S.aHex && end.aRoot === true && end.bRoot === false && end.all && end.steps === 1 && end.undeliverable === 0,
    JSON.stringify({ late: { ...late, defer: late.defer?.slice(0, 8) ?? null }, split, deferNewer: deferNewer?.slice(0, 8) ?? null, end }));
}
{
  // #2: A holds nothing. It yields directly. Bare signed writes arrive at A.
  for (const [name, o] of [['empty', {}], ['bOnly', { bBody: true }]]) {
    const S = await beaconScene(`trow-f-promote-${name}`, o);
    const got = [];
    for (const [k, dt] of [[20, 0], [21, 5_000], [22, 15_000], [23, 45_000], [24, 120_000]]) {
      S.fab.clock += dt; beacon(S, S.A, S.B, 6);                       // B is alive and beaconing, as a root does
      const id = await S.stamp(S.A, k);
      got.push(S.bRole().cacheIds.has(id));
    }
    const r = { got, promotes: S.rows(S.A, 'root-transition').filter((l) => l.ctx.isRoot === true && l.ctx.why === 'terminal-promote').length, ...S.snap() };
    check(`F3 (${name}) A held nothing and yielded through an empty round. Five bare signed writes at A over 186 s are each stamped at B; A never promotes and stays at epoch 5 (until r3: the first one promoted A at epoch 7, two roots, and only A cached it)`,
      r.got.length === 5 && r.got.every(Boolean) && r.promotes === 0 && S.oneRootB(S.snap()), JSON.stringify(r));
  }
  // Departure recovery is kept: B leaves, its beacons stop, the record runs out, and A takes the root on the next write.
  const S = await beaconScene('trow-f-promote-departed', {});
  S.B.alive = false;
  S.fab.clock += 60_000; await S.stamp(S.A, 40);
  const inside = { aRoot: S.aRole().isRoot };
  S.fab.clock += HOLD; const id = await S.stamp(S.A, 41);
  check('F4 departure recovery is kept: the winner leaves and its beacons stop. One minute on A still holds. With no beacon to refresh them the hold and the accepted-winner record run out at 300 s; the next bare write finds no hold and A takes the root and stamps it',
    inside.aRoot === false && S.aRole().isRoot === true && S.aRole().cacheIds.has(id) && S.rows(S.A, 'root-hold-expired').length === 1 && S.rows(S.A, 'merge-record-expired').length === 1, JSON.stringify({ inside, aRoot: S.aRole().isRoot, has: S.aRole().cacheIds.has(id), expired: S.rows(S.A, 'root-hold-expired').length, record: S.rows(S.A, 'merge-record-expired').length }));
}
{
  // #3: asymmetric beacon loss, both empty.
  const mk = async (name) => {
    const S = await splitScene(name, { wOpts: CUT, lOpts: CUT });
    S.wRole.epoch = 5; S.lRole.epoch = 6;
    S.A = S.W; S.B = S.Ln; S.aHex = idHex(S.wId).toLowerCase(); S.bHex = idHex(S.lId).toLowerCase();
    S.A.am.saturated = () => false; S.B.am.saturated = () => false;
    S.aRole = () => S.A.am.axonRoles.get(S.Lt.topicId); S.bRole = () => S.B.am.axonRoles.get(S.Lt.topicId);
    S.rows = (n, ev) => S.logs(n, ev);
    const up = (n) => (n.am._upstream.get(S.Lt.topicId) || [])[0] || null;
    S.snap = () => ({ aRoot: S.aRole()?.isRoot === true, bRoot: S.bRole()?.isRoot === true, aUp: up(S.A), bUp: up(S.B), aEpoch: S.aRole()?.epoch, bEpoch: S.bRole()?.epoch });
    return S;
  };
  const one = await mk('trow-f-asym-a');
  beacon(one, one.A, one.B, 6); await one.fab.settle();              // only A hears B: A yields
  const yielded = one.snap();
  one.fab.clock += 1000; await one.trigger();                        // B, which heard nothing, names the closer A on distance and steps down
  const s1 = one.snap();
  check('F5 both empty and ONLY A hears the other\'s beacon: A offers itself to B and yields through an empty round, so B LEARNS that A yielded though it never heard A\'s beacon. B\'s verify one second later names the closer A with no epoch, and B does not step down and does not offer (until r3: it stepped down, and there was no root). ONE root, B, with one upstream',
    yielded.aRoot === false && yielded.bRoot === true && s1.aRoot === false && s1.bRoot === true && s1.aUp === one.bHex && s1.bUp === null && s1.bEpoch === 6 && one.rows(one.B, 'merge-offer').length === 0 && one.rows(one.B, 'merge-candidate-unsettled').length === 1 && one.bRole().merge.yielded.has(one.aHex) && one.rows(one.B, 'root-transition').filter((l) => l.ctx.isRoot === false).length === 0, JSON.stringify({ yielded, s1 }));
  const two = await mk('trow-f-asym-301');
  beacon(two, two.A, two.B, 6); beacon(two, two.B, two.A, 5); await two.fab.settle();
  two.fab.clock += 301_000; await two.trigger();                     // no beacon for 301 s: B's record of A has gone, and it names A on distance
  const s2 = two.snap();
  check('F6 both beacons heard, then 301 s with none: A\'s hold has run out and B\'s record of A has gone. B names A on distance and OFFERS; A is free, accepts, and takes an empty hand-over; B steps down only at that round\'s last step. ONE root (A, epoch 7) and one upstream (until r3: none)',
    s2.aRoot === true && s2.bRoot === false && s2.aUp === null && s2.bUp === two.aHex && s2.aEpoch === 7 && two.rows(two.A, 'merge-stage-promoted').length === 1 && two.rows(two.B, 'merge-step5').length === 1, JSON.stringify(s2));
  const three = await mk('trow-f-asym-b');
  beacon(three, three.B, three.A, 5); await three.fab.settle();      // only B hears A
  three.fab.clock += 1000; await three.trigger();
  const s3 = three.snap();
  beacon(three, three.A, three.B, 6); await three.fab.settle();      // A hears B at last
  const s3b = three.snap();
  check('F7 ONLY B hears the other\'s beacon: B outranks what it heard and keeps its root, and A, which heard nothing, keeps its own. Two roots stand, never none, until A hears B; then A yields and there is one. (Nothing here makes B tell A; a root\'s beacons do that.)',
    s3.aRoot === true && s3.bRoot === true && s3b.aRoot === false && s3b.bRoot === true && s3b.aUp === three.bHex && s3b.bUp === null, JSON.stringify({ s3, s3b }));
  // A STALE subscribe (Aster f63cd281 #2): B's own renewal from when it was A's child, delivered after A yielded to B.
  const four = await mk('trow-f-stale-sub');
  beacon(four, four.A, four.B, 6); await four.fab.settle();
  const before = four.snap();
  await four.A.handlers.get('pubsub:sub')({ topicId: idHex(four.Lt.topicId), via: [four.aHex], subscriberId: four.bHex, since: 0 }, { targetId: four.wId, isTerminal: true, hopCount: 1, fromId: four.bHex, originId: four.bHex });
  await four.A.handlers.get('pubsub:sub')({ topicId: idHex(four.Lt.topicId), via: [], subscriberId: four.bHex, since: 0 }, { targetId: four.wId, isTerminal: true, hopCount: 1, fromId: four.bHex, originId: four.bHex });
  await four.fab.settle();
  const s4 = four.snap();
  check('F8 an ordinary subscribe from the root this node holds toward, pinned to it or bare, is NOT a relinquishment: A stays non-root at epoch 5, the hold stands, B is still the one root (r3 promoted A at epoch 7 beside B on exactly this frame; that rule is gone)',
    before.aRoot === false && s4.aRoot === false && s4.aEpoch === 5 && s4.bRoot === true && four.A.am._stepDownHold.get(four.Lt.topicId)?.to === four.bHex, JSON.stringify({ before, s4 }));
}

console.log('\n[H] the last empty root gives up only to a successor that accepted (r4; Aster f63cd281 #1)');
{
  // B is the ONLY root and holds nothing. A is a closer node with no role. B's verify names it.
  const mk = async (name, drop = null) => {
    const S = await splitScene(name, { wOpts: CUT, lOpts: CUT });
    S.lRole.epoch = 6;
    S.A = S.W; S.B = S.Ln; S.aHex = idHex(S.wId).toLowerCase(); S.bHex = idHex(S.lId).toLowerCase();
    S.A.am.saturated = () => false; S.B.am.saturated = () => false;
    S.A.am.axonRoles.delete(S.Lt.topicId);
    S.aRole = () => S.A.am.axonRoles.get(S.Lt.topicId); S.bRole = () => S.B.am.axonRoles.get(S.Lt.topicId);
    S.rows = (n, ev) => S.logs(n, ev);
    S.snap = () => ({ aRoot: S.aRole()?.isRoot === true, aStaging: !!S.aRole()?.staging, bRoot: S.bRole()?.isRoot === true, bGate: !!S.bRole()?.merge?.gate, bEpoch: S.bRole()?.epoch });
    S.sweep = async (ms) => { S.fab.clock += ms; S.A.am._mergeSweep(S.fab.clock); S.B.am._mergeSweep(S.fab.clock); await S.fab.settle(); };
    await S.fab.settle();                                            // installs the wire tap before the first frame
    if (drop) S.fab.tap = (j) => (drop(j) ? null : j);
    return S;
  };
  const ok = await mk('trow-h-accept');
  await ok.trigger();
  check('H1 control: the successor accepts. B offers, A stages an EMPTY hand-over, admits it and acknowledges; only then does B step down. One root, A; B never stepped down before the acknowledgement',
    ok.snap().aRoot === true && ok.snap().bRoot === false && ok.rows(ok.A, 'merge-acked').length === 1 && ok.rows(ok.B, 'merge-step5').length === 1 && ok.rows(ok.B, 'root-transition').filter((l) => l.ctx.isRoot === false).every((l) => l.ctx.why === 'merge-step5'), JSON.stringify(ok.snap()));
  const res = {};
  for (const [name, drop] of [['the offer', (j) => j.type === 'pubsub:mergeoffer'], ['the first pull', (j) => j.type === 'pubsub:pullup'], ['every frame', (j) => j.type === 'pubsub:replayup'], ['the acknowledgement', (j) => j.type === 'pubsub:replayack']]) {
    const S = await mk(`trow-h-lost-${name.replace(/ /g, '-')}`, drop);
    await S.trigger();
    const at0 = S.snap();
    await S.sweep(16_000); await S.sweep(20_000);
    const end = S.snap();
    res[name] = { at0, end, demotes: S.rows(S.B, 'root-transition').filter((l) => l.ctx.isRoot === false).length, legacy: S.rows(S.B, 'merge-legacy-fallback').length };
  }
  check('H2 LOST: the offer, the first pull, every data frame, or the acknowledgement. In each case B is still the root 36 s later, at its own epoch, with its gate clear; it never stepped down, and no legacy fallback fired. A is not root',
    Object.values(res).every((v) => v.at0.bRoot && v.end.bRoot && !v.end.bGate && v.end.bEpoch === 6 && !v.end.aRoot && v.demotes === 0 && v.legacy === 0), JSON.stringify(res));
  const ns = await mk('trow-h-not-serving');
  ns.A.am.dht.servingCapable = () => false;
  await ns.trigger();
  check('H3 REFUSED: the successor cannot serve. It answers not-root; B keeps the root (r3: the hold was dropped before the promotion declined, and there was no root)',
    ns.snap().bRoot === true && ns.snap().aRoot === false && !ns.snap().aStaging && ns.rows(ns.B, 'merge-refused').at(-1)?.ctx.why === 'not-root', JSON.stringify(ns.snap()));
  // RETRY: the offer is lost once. The next verify offers again under a fresh round id and the hand-over completes.
  let lost = 0;
  const rt = await mk('trow-h-retry', (j) => j.type === 'pubsub:mergeoffer' && ++lost === 1);
  await rt.trigger(); await rt.sweep(16_000);
  const afterLoss = rt.snap();
  rt.fab.clock += 1_000; await rt.trigger();
  const corrs = rt.rows(rt.B, 'merge-offer').map((l) => l.ctx.corr);
  check('H4 RETRY: the first offer is lost, B stays root; the next verify offers again under a FRESH round id and the hand-over completes: one root, A',
    afterLoss.bRoot === true && afterLoss.aRoot === false && corrs.length === 2 && corrs[0] !== corrs[1] && rt.snap().aRoot === true && rt.snap().bRoot === false, JSON.stringify({ afterLoss, corrs, end: rt.snap() }));
  // The COMPLETION is lost: B has stepped down on A's acknowledgement, and the frame that tells A so never arrives.
  let dropped = 0;
  const cp = await mk('trow-h-completion', (j) => j.type === 'pubsub:sub' && j.payload?.merge && ++dropped === 1);
  await cp.trigger();
  const gap = { ...cp.snap(), completing: !!cp.bRole().merge?.completing };
  cp.B.am._sendSubscribe(cp.Lt.topicId); await cp.fab.settle();       // B's next subscribe renewal carries the completion again
  const healed = { ...cp.snap(), completing: !!cp.bRole().merge?.completing };
  const epochA = cp.aRole().epoch;
  cp.B.am._sendSubscribe(cp.Lt.topicId); await cp.fab.settle();       // and a third copy changes nothing
  check('H5 the COMPLETION is lost after A acknowledged and B stepped down: A is staged, not yet root, and B keeps completing. B\'s next subscribe carries the completion again and A takes the root; another copy after that changes nothing. This gap is the existing round\'s, bounded by the renewal, and it is the same for a topic that holds messages',
    dropped >= 1 && gap.aRoot === false && gap.aStaging === true && gap.bRoot === false && gap.completing === true && healed.aRoot === true && healed.bRoot === false && healed.completing === false && cp.aRole().epoch === epochA && cp.aRole().isRoot === true,
    JSON.stringify({ gap, healed }));
  // A WRITE ACROSS THAT WINDOW (Aster ee7f1735): the completion is lost; a signed write reaches each endpoint; then
  // the renewal heals it and the publisher RETRIES the same envelope twice.
  let dropped2 = 0;
  const wr = await mk('trow-h-completion-write', (j) => j.type === 'pubsub:sub' && j.payload?.merge && ++dropped2 === 1);
  await wr.trigger();
  wr.fab.clock += 10;
  const env = await buildEnvelope({ topic: wr.Lt.desc, message: { k: 77 }, seq: 77, identity: author, ts: wr.fab.clock });
  const send = async (node) => { await node.handlers.get('pubsub:pub')({ topicId: idHex(wr.Lt.topicId), json: JSON.stringify(env) }, wr.meta(node)); await wr.fab.settle(); };
  await send(wr.A); await send(wr.B);
  const inGap = { atA: wr.aRole().cacheIds?.has(env.msgId) === true, atB: wr.bRole().cacheIds?.has(env.msgId) === true, undeliverable: wr.rows(wr.A, 'undeliverable').length + wr.rows(wr.B, 'undeliverable').length };
  wr.B.am._sendSubscribe(wr.Lt.topicId); await wr.fab.settle();       // the renewal carries the completion again
  const healed2 = { aRoot: wr.aRole().isRoot === true, has: wr.aRole().cacheIds.has(env.msgId) };
  await send(wr.A); await send(wr.B);                                  // the publisher's retry, at either endpoint
  const after = { n: wr.aRole().cache.filter((c) => c.msgId === env.msgId).length, total: wr.aRole().cache.length, aRoot: wr.aRole().isRoot === true, bRoot: wr.bRole().isRoot === true };
  check('H6 a signed write that arrives at EITHER endpoint inside that window is not stored and is reported undeliverable: it is NOT silently dropped. The renewal restores the root but does not bring the write back by itself. The publisher\'s retry of the SAME envelope, sent twice, leaves exactly ONE copy at the root. (A real publisher\'s automatic retry is not exercised here)',
    inGap.atA === false && inGap.atB === false && inGap.undeliverable >= 2 && healed2.aRoot === true && healed2.has === false && after.n === 1 && after.total === 1 && after.aRoot && !after.bRoot, JSON.stringify({ inGap, healed2, after }));
  // UNREACHABLE, then restored (cutover on), with the split's age visible.
  const un = await mk('trow-h-unreachable', (j) => j.type === 'pubsub:mergeoffer');
  const ages = [];
  for (let i = 0; i < 3; i++) { un.fab.clock += 1_000; await un.trigger(); await un.sweep(16_000); const row = un.rows(un.B, 'merge-offer-timeout').at(-1)?.ctx; ages.push([row?.unanswered, row?.sinceMs, un.B.am.inspectRoles().find((r) => r.topicId === idHex(un.Lt.topicId))?.unansweredOffer?.attempts]); }
  const standing = un.snap();
  un.fab.tap = null; un.fab.clock += 1_000; await un.trigger();
  const insp = un.B.am.inspectRoles().find((r) => r.topicId === idHex(un.Lt.topicId));
  check('H7 UNREACHABLE (cutover on): three offers go unanswered. The root keeps its claim each time, and the split has an AGE: the timeout row and inspectRoles count the unanswered offers 1, 2, 3 from the first. RESTORED: the next offer is accepted, the hand-over completes, one root, and the count is gone',
    ages.map((a) => a[0]).join() === '1,2,3' && ages.map((a) => a[2]).join() === '1,2,3' && ages[2][1] > ages[0][1] && standing.bRoot === true && standing.aRoot === false && un.snap().aRoot === true && un.snap().bRoot === false && insp?.unansweredOffer === null,
    JSON.stringify({ ages, standing, end: un.snap(), insp: insp?.unansweredOffer }));
  // THE SCHEDULER SENDS THE COMPLETION AGAIN (r5; Aster fe7fca07). No hand call: only refreshTick, every 5 s.
  const tick = async (S, n = 1) => { for (let i = 0; i < n; i++) { S.fab.clock += 5_000; S.A.am.saturated = () => false; S.B.am.saturated = () => false; S.B.am.refreshTick(); await S.fab.settle(); } };   // the OLD root's scheduler is the one under test
  const merges = (S) => S.B.routed.filter((j) => j.type === 'pubsub:sub' && j.payload?.merge).length;
  {
    let lostC = 0;
    const sc = await mk('trow-h-sched-none', (j) => j.type === 'pubsub:sub' && j.payload?.merge && ++lostC === 1);
    await sc.trigger();
    const gapS = { ...sc.snap(), completing: !!sc.bRole()?.merge?.completing, subs: sc.bRole().subscribers.size, own: sc.B.am.mySubscriptions.has(sc.Lt.topicId), sent: merges(sc) };
    await tick(sc);
    const one = { ...sc.snap(), completing: !!sc.bRole()?.merge?.completing, sent: merges(sc) };
    check('H9 the completion is lost and the old root has NO subscriber and no subscription of its own: the scheduler sends it again at the next 5 s tick, and the successor takes the root (until r5: it was sent ONCE, and nobody was root)',
      gapS.aRoot === false && gapS.bRoot === false && gapS.completing && gapS.subs === 0 && gapS.own === false && gapS.sent === 1 && one.aRoot === true && one.bRoot === false && one.sent === 2 && one.completing === false, JSON.stringify({ gapS, one }));
    // LATE DUPLICATE: the frame that was lost arrives after all.
    const lost = sc.fab.sent.find((j) => j.type === 'pubsub:sub' && j.payload?.merge);
    const epochA = sc.aRole().epoch, staleBefore = sc.rows(sc.A, 'merge-stale').length;
    await sc.A.handlers.get(lost.type)({ ...lost.payload }, { ...lost.meta }); await sc.fab.settle();
    await tick(sc, 3);
    check('H10 the LOST completion arrives late, after the retry healed it: nothing changes. A is root at the same epoch, B sends no further completion over three more ticks (the round is closed)',
      sc.aRole().isRoot === true && sc.aRole().epoch === epochA && sc.bRole()?.isRoot !== true && merges(sc) === 2 && !sc.bRole()?.merge?.completing, JSON.stringify({ aRoot: sc.aRole().isRoot, epoch: [epochA, sc.aRole().epoch], sent: merges(sc), stale: sc.rows(sc.A, 'merge-stale').length - staleBefore }));
  }
  {
    // The old root has its OWN app subscription, renewed a moment ago at a 60 s interval.
    let lostC = 0;
    const so = await mk('trow-h-sched-own', (j) => j.type === 'pubsub:sub' && j.payload?.merge && ++lostC === 1);
    so.B.am.mySubscriptions.set(so.Lt.topicId, { since: 0, interval: 60_000, lastRenewSent: so.fab.clock });
    await so.trigger();
    so.B.am.mySubscriptions.get(so.Lt.topicId).lastRenewSent = so.fab.clock; so.B.am.mySubscriptions.get(so.Lt.topicId).interval = 60_000;
    const before = { ...so.snap(), sent: merges(so) };
    await tick(so);
    check('H11 the old root holds its OWN subscription, renewed a moment ago at a 60 s interval: the completion is NOT held back by that backoff. It goes out at the next 5 s tick and the successor takes the root (until r5: at +60 s, after a publisher has given up)',
      before.aRoot === false && before.bRoot === false && so.snap().aRoot === true && merges(so) >= 2, JSON.stringify({ before, after: so.snap(), sent: merges(so) }));
  }
  {
    // MERGE_CLOSED is lost every time: the old root keeps sending the completion, harmlessly, and STOPS at retention.
    const lc2 = await mk('trow-h-sched-closed', (j) => j.type === 'pubsub:mergeclosed');
    await lc2.trigger();
    const start = { ...lc2.snap(), completing: !!lc2.bRole()?.merge?.completing, sent: merges(lc2) };
    await tick(lc2, 4);
    const during = { ...lc2.snap(), completing: !!lc2.bRole()?.merge?.completing, sent: merges(lc2), aEpoch: lc2.aRole().epoch };
    lc2.fab.clock += 800_000; lc2.B.am._mergeSweep(lc2.fab.clock); await lc2.fab.settle();   // past the record's retention (194.5 s + 600 s + 5 s)
    const sentAtStop = merges(lc2);
    await tick(lc2, 3);
    check('H12 MERGE_CLOSED is lost every time: the successor is root from the first completion and stays root at one epoch while the old root repeats the completion at each tick (4 more in 20 s). At the record\'s retention the old root stops: no completion in three further ticks',
      start.aRoot === true && start.completing === true && during.aRoot === true && during.sent === start.sent + 4 && during.completing === true && lc2.aRole().epoch === during.aEpoch && !lc2.bRole()?.merge?.completing && merges(lc2) === sentAtStop && lc2.snap().aRoot === true && lc2.snap().bRoot === false,
      JSON.stringify({ start, during, sentAtStop, end: merges(lc2), completing: !!lc2.bRole()?.merge?.completing }));
  }
  {
    // ONE MERGE_CLOSED is lost (r6; Aster 3c399c68), distinct from losing every one.
    let lostClosed = 0;
    const oc = await mk('trow-h-sched-closed-once', (j) => j.type === 'pubsub:mergeclosed' && ++lostClosed === 1);
    await oc.trigger();
    const start = { ...oc.snap(), completing: !!oc.bRole()?.merge?.completing, sent: merges(oc), aEpoch: oc.aRole().epoch };
    await tick(oc);
    const one = { completing: !!oc.bRole()?.merge?.completing, sent: merges(oc), again: oc.rows(oc.A, 'merge-closed-again').length, stale: oc.rows(oc.A, 'merge-stale').length };
    await tick(oc, 6);
    check('H13 ONE MERGE_CLOSED is lost: the old root repeats its completion at the next tick; the successor recognises a round it already completed and answers MERGE_CLOSED again, applying nothing. The old root stops there: 2 completions in all, none in six further ticks (until r6: 159 stale repeats to the 800 s retention). Same root, same epoch',
      lostClosed >= 1 && start.aRoot === true && start.completing === true && start.sent === 1 && one.completing === false && one.sent === 2 && one.again === 1 && one.stale === 0 && merges(oc) === 2 && oc.aRole().isRoot === true && oc.aRole().epoch === start.aEpoch && oc.A.am.axonRoles.get(oc.Lt.topicId).sync.closedRounds.size === 1,
      JSON.stringify({ start, one, end: merges(oc) }));
    // A repeat that is NOT exact (another node, another epoch) is still stale; and the memory is dropped at retention.
    const corr = [...oc.aRole().sync.closedRounds.keys()][0];
    const roundEpoch = oc.aRole().sync.closedRounds.get(corr).winnerEpoch;      // the epoch the round was completed under
    const other = idHex(oc.lId ^ 0xffn).toLowerCase();
    const r1 = oc.A.am._mergeCompleteOnSub(oc.aRole(), other, { via: [], merge: { corr, winner: oc.aHex, winnerEpoch: roundEpoch, loserEpoch: 6, hash: 'x' } });        // right round, WRONG node
    const afterOther = oc.rows(oc.A, 'merge-closed-again').length;
    const r2 = oc.A.am._mergeCompleteOnSub(oc.aRole(), oc.bHex, { via: [], merge: { corr, winner: oc.aHex, winnerEpoch: roundEpoch + 1, loserEpoch: 6, hash: 'x' } });   // right node, WRONG epoch
    const afterEpoch = oc.rows(oc.A, 'merge-closed-again').length;
    const r3 = oc.A.am._mergeCompleteOnSub(oc.aRole(), oc.bHex, { via: [], merge: { corr, winner: oc.aHex, winnerEpoch: roundEpoch, loserEpoch: 6, hash: 'x' } });       // control: the exact repeat
    const againAfter = oc.rows(oc.A, 'merge-closed-again').length;
    oc.fab.clock += 800_000; oc.A.am._mergeSweep(oc.fab.clock);
    check('H14 the re-answer is a repeated CLOSURE REQUEST for a completed round, matched on round id, loser, winner and the winning epoch (the export hash and the loser epoch are NOT rechecked; it is not a claim of an identical export): the round\'s id from ANOTHER node, or from the right node at another epoch, is stale and gets no answer, while the matching repeat is answered once more; the memory of the round is dropped at the record\'s retention',
      r1 === false && afterOther === 1 && r2 === false && afterEpoch === 1 && r3 === false && againAfter === 2 && oc.aRole().sync.closedRounds.size === 0, JSON.stringify({ afterOther, afterEpoch, againAfter, left: oc.aRole().sync.closedRounds.size }));
  }
  // THE LEGACY FALLBACK, separately: cutover OFF on the root, an offer that is never answered.
  const lf = await splitScene('trow-h-legacy', { wOpts: {}, lOpts: {} });
  lf.lRole.epoch = 6; lf.W.am.axonRoles.delete(lf.Lt.topicId); lf.W.am.saturated = () => false; lf.Ln.am.saturated = () => false;
  await lf.fab.settle(); lf.fab.tap = (j) => (j.type === 'pubsub:mergeoffer' ? null : j);
  await lf.trigger();
  const lfBefore = lf.Ln.am.axonRoles.get(lf.Lt.topicId).isRoot;
  lf.fab.clock += 16_000; lf.Ln.am._mergeSweep(lf.fab.clock); await lf.fab.settle();
  check('H8 the legacy fallback, on its own: with CUTOVER off, an offer whose route was confirmed and that nobody answers is read as a legacy winner; the root steps down toward it at the offer timeout (merge-legacy-fallback). That path is unchanged and is what cutover removes',
    lfBefore === true && lf.logs(lf.Ln, 'merge-legacy-fallback').length === 1 && lf.Ln.am.axonRoles.get(lf.Lt.topicId).isRoot === false, JSON.stringify({ lfBefore, fallback: lf.logs(lf.Ln, 'merge-legacy-fallback').length, timeouts: lf.logs(lf.Ln, 'merge-offer-timeout').map((l) => l.ctx) }));
}

console.log('\n[PB] placement: a floor, a backoff, and a live channel (r2; Aster c9ba1ea0)');
{
  const S = await scene('trow-placement-backoff');
  let live = null; S.B.am.dht.isLive = () => live;
  await S.verifyB();                                               // A yields to B: the first yield
  const y1 = { ...S.bRole().merge.yielded.get(S.aHex) };
  live = false;
  await S.verifyB(HOLD + 2_000);                                   // past the floor, but B holds NO channel to A
  const unreachable = { offers: S.rows(S.B, 'merge-offer').length, why: S.rows(S.B, 'merge-candidate-unsettled').at(-1)?.ctx.why, aRoot: S.aRole().isRoot };
  live = true;
  await S.verifyB(1_000);                                          // the channel is back: B places the root at A
  const placed = { aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, transfers: S.transfers() };
  check('PB1 the first yield blocks a distance nomination for one hold (300 s). Past it, with NO live channel to the node that yielded, B still offers nothing (unsettled, unreachable). With the channel back, B places the root at the closer A',
    y1.n === 1 && y1.until - y1.at === HOLD && unreachable.offers === 1 && unreachable.why === 'unreachable' && unreachable.aRoot === false && placed.aRoot === true && placed.bRoot === false && placed.transfers === 2,
    JSON.stringify({ y1: { n: y1.n, waitMs: y1.until - y1.at }, unreachable, placed }));
  // A's link fails again: B (epoch now 8 after promotion elsewhere) wins the next meeting, and A yields a SECOND time.
  const rec = S.bRole().merge.yielded.get(S.aHex);
  S.fab.clock += 400_000;                                          // A got the root back after the floor, and yields again
  const second = { ...S.B.am._mergeNoteYield(S.bRole(), S.aHex) };
  S.fab.clock += 700_000;
  const third = { ...S.B.am._mergeNoteYield(S.bRole(), S.aHex) };
  S.fab.clock += 1_000;
  const thirdAgain = { ...S.B.am._mergeNoteYield(S.bRole(), S.aHex) };      // the same yield heard twice (the step-down, then a held answer one second later)
  S.fab.clock += 3_600_001 + 2_400_000;
  const fresh = { ...S.B.am._mergeNoteYield(S.bRole(), S.aHex) };
  check('PB2 a node that yields AGAIN waits longer: the second yield within the window blocks 600 s, the third 1,200 s; the same yield heard twice is not counted twice; a yield more than an hour after the last starts again at 300 s',
    rec?.n === 1 && second.n === 2 && second.until - second.at === 600_000 && third.n === 3 && third.until - third.at === 1_200_000 && thirdAgain.n === 3 && fresh.n === 1 && fresh.until - fresh.at === HOLD,
    JSON.stringify({ first: rec?.n, second: [second.n, second.until - second.at], third: [third.n, third.until - third.at], thirdAgain: thirdAgain.n, fresh: [fresh.n, fresh.until - fresh.at] }));
}

console.log('\n[W] writes and deletes after the meeting; [D] a real departure');
{
  const S = await scene('trow-writes');
  await S.verifyB(); await S.verifyB(1000);
  const id = await S.stamp(S.A, 20);                               // a publisher's write still arrives at A, the closest node
  const victim = S.ids[0];
  await S.kill(S.A, victim, 1);                                    // and a delete
  const w = { aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, atB: S.bRole().cacheIds.has(id), killedAtB: !S.bRole().cacheIds.has(victim), transfers: S.transfers(), staged: S.rows(S.A, 'merge-stage-start').length };
  check('W1 after the one transfer a write and a delete that arrive at A (it is still the closest node) are applied at the root B: the body is in B\'s cache, the deleted one is gone from it, A is still no root and nothing else moved',
    w.aRoot === false && w.bRoot === true && w.atB && w.killedAtB && w.transfers === 1 && w.staged === 0, JSON.stringify(w));
}
{
  const S = await scene('trow-departure');
  let live = true; S.A.am.dht.isLive = () => live;
  await S.verifyB();
  live = false; S.B.alive = false;                                 // B has really left: no channel, no beacons
  const third = idHex(S.lId ^ 1n).toLowerCase();
  const offer = (c) => ({ topicId: idHex(S.Lt.topicId), corr: c.repeat(32), loser: third, loserEpoch: 9, count: 4, hw: 1, handoff: 1, timing: S.A.am._mergeTiming() });
  S.fab.clock += 60_000;
  const n0 = S.A.routed.length;
  S.A.am._stageOffer(S.Lt.topicId, S.aRole(), third, offer('e'));
  const inside = { declined: S.A.routed.slice(n0).some((j) => j.type === 'pubsub:replayack' && j.payload?.held === 1), staging: !!S.aRole().staging };
  S.fab.clock += HOLD;                                             // the accepted-winner record runs out; the winner's channel is dead
  S.A.am._stageOffer(S.Lt.topicId, S.aRole(), third, offer('f'));
  const after = { hold: !!S.A.am._stepDownHold.get(S.Lt.topicId), staging: !!S.aRole().staging, released: S.rows(S.A, 'root-hold-released').map((l) => l.ctx.why).join() };
  check('D1 the winner really DEPARTS one minute after A yielded to it. A third root\'s offer inside the hold is still declined (the accepted-winner record stands for one hold, as it does for promotion). When that record runs out at 300 s the hold is released as held-root-departed and the next offer is staged: A is held out for one hold, never longer',
    inside.declined === true && inside.staging === false && after.hold === false && after.staging === true && after.released === 'held-root-departed', JSON.stringify({ inside, after }));
}

console.log('\n[T] the stall clock');
const IDLE = 30_000, OUTER = 194_500;
// A learns of B with its epoch and offers; B pulls. `drop` decides which frames are lost.
async function stalled(name, drop) {
  const S = await scene(name);
  S.fab.tap = (j) => (drop(j) ? null : j);
  S.A.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon');
  await S.fab.settle();
  S.sweep = async (ms) => { S.fab.clock += ms; S.A.am._mergeSweep(S.fab.clock); S.B.am._mergeSweep(S.fab.clock); await S.fab.settle(); };
  return S;
}
{
  // Every REPLAYUP frame after the header is lost: the round is bound, the gate is set, and nothing moves.
  let seen = 0;
  const S = await stalled('trow-stall', (j) => j.type === 'pubsub:replayup' && ++seen > 1);
  const bound = { gate: !!S.aRole().merge.gate, corr: S.aRole().merge.gate?.corr, pull: S.bRole().sync.openPulls.size, progress: Number.isFinite(S.aRole().merge.gate?.progressAt) };
  await S.sweep(IDLE - 2_000);
  const early = { gate: !!S.aRole().merge.gate, aborts: S.rows(S.A, 'merge-abort').length };
  // A duplicate of the pull A already answered arrives: an invalid cursor. It must not count as progress.
  const dup = S.B.routed.filter((j) => j.type === 'pubsub:pullup').at(0)?.payload;
  const invBefore = S.rows(S.A, 'merge-cursor-invalid').length;
  await S.A.handlers.get('pubsub:pullup')({ ...dup }, { targetId: S.wId, isTerminal: true, hopCount: 1, fromId: S.bHex });
  const dupSeen = S.rows(S.A, 'merge-cursor-invalid').length - invBefore;
  await S.sweep(4_000);                                            // 32 s since the last VALID progress; 4 s since the duplicate
  const abort = S.rows(S.A, 'merge-abort').at(-1)?.ctx;
  const after = { gate: !!S.aRole().merge.gate, aRoot: S.aRole().isRoot, cache: S.ids.every((id) => S.aRole().cacheIds.has(id)), stall: S.aRole().merge.stall, bPull: S.bRole().sync.openPulls.size, bStalled: S.rows(S.B, 'merge-pull-stalled').length, bRoot: S.bRole().isRoot, transfers: S.transfers() };
  check('T1 a bound round whose frames stop arriving is ended at the stall clock, not at the 194.5 s outer bound: nothing at 28 s; a DUPLICATE pull (an invalid cursor) does not reset the clock; at 32 s the loser aborts as stalled, keeps its root and every body, and the winner drops its pull. No authority moved',
    bound.gate && bound.pull === 1 && bound.progress && early.gate === true && early.aborts === 0 && dupSeen === 1 && abort?.why === 'stalled' && abort.idleMs >= IDLE && abort.idleMs < OUTER
      && after.gate === false && after.aRoot === true && after.cache && after.bPull === 0 && after.bStalled === 1 && after.bRoot === true && after.transfers === 0 && after.stall?.n === 1,
    JSON.stringify({ bound: { ...bound, corr: undefined }, early, dupSeen, abort, after: { ...after, stall: after.stall && { n: after.stall.n, waitMs: after.stall.until - S.fab.clock } } }));
  // A completion under the dead round arrives late.
  const staleBefore = S.rows(S.A, 'merge-stale').length;
  await S.A.handlers.get('pubsub:replayack')({ topicId: idHex(S.Lt.topicId), corr: bound.corr, winner: S.bHex, winnerEpoch: 6, loser: S.aHex, loserEpoch: 5, disposition: 'full', retained: 3, delsActive: 0, hash: 'x' }, { targetId: S.wId, isTerminal: true, hopCount: 1, fromId: S.bHex });
  const lateOk = S.rows(S.A, 'merge-stale').length === staleBefore + 1 && S.aRole().isRoot === true;
  // The retry waits out the backoff, then takes a FRESH corr and completes.
  S.fab.tap = null; seen = 0;
  S.fab.clock += 5_000;
  S.A.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon'); await S.fab.settle();
  const tooSoon = { offers: S.rows(S.A, 'merge-offer').length, outcome: S.A.am._candidateOutcome };
  S.fab.clock += 11_000;
  S.A.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon'); await S.fab.settle();
  const retried = { offers: S.rows(S.A, 'merge-offer').map((l) => l.ctx.corr), aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot, transfers: S.transfers(), stall: S.aRole().merge.stall, bodies: S.ids.every((id) => S.bRole().cacheIds.has(id)) };
  check('T2 a completion that arrives under the dead round is stale and moves nothing. The retry is held back by the backoff (no offer 5 s later), then goes out under a FRESH round id 16 s later and completes: one transfer, every body at the winner, the backoff cleared',
    lateOk && tooSoon.offers === 1 && tooSoon.outcome === 'standing' && retried.offers.length === 2 && retried.offers[0] !== retried.offers[1] && retried.aRoot === false && retried.bRoot === true && retried.transfers === 1 && retried.stall === null && retried.bodies,
    JSON.stringify({ lateOk, tooSoon, retried }));
}
{
  // The backoff doubles while the same winner keeps stalling.
  const S = await stalled('trow-stall-backoff', (j) => j.type === 'pubsub:replayup');
  const waits = [];
  for (let i = 0; i < 3; i++) {
    await S.sweep(IDLE + 1_000);
    waits.push(S.aRole().merge.stall.until - S.fab.clock);
    S.fab.clock = S.aRole().merge.stall.until + 1;
    S.A.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon'); await S.fab.settle();
  }
  check('T3 three rounds to the same winner stall one after another: the wait before the next offer is 15 s, then 30 s, then 60 s; the loser is still root with its custody after all three',
    waits.join() === '15000,30000,60000' && S.aRole().isRoot === true && S.ids.every((id) => S.aRole().cacheIds.has(id)) && S.rows(S.A, 'merge-abort').filter((l) => l.ctx.why === 'stalled').length === 3, JSON.stringify({ waits, aborts: S.rows(S.A, 'merge-abort').map((l) => l.ctx.why) }));
}
{
  // A round that is waiting by design (step 5 deferred for a second holder) is not stalled; its own bound still ends it.
  const S = await stalled('trow-stall-deferred', (j) => j.type === 'pubsub:replayup');
  const m = S.aRole().sync.openMerges.get(S.aRole().merge.gate.corr);
  m.deferred = { leaseOk: () => true };
  await S.sweep(IDLE + 10_000);
  const waiting = { gate: !!S.aRole().merge.gate, aborts: S.rows(S.A, 'merge-abort').length };
  await S.sweep(OUTER);
  check('T4 a round whose step 5 is DEFERRED is not ended by the stall clock at 40 s; the 194.5 s outer bound still ends it (why timeout)',
    waiting.gate === true && waiting.aborts === 0 && S.aRole().merge.gate === null && S.rows(S.A, 'merge-abort').at(-1)?.ctx.why === 'timeout', JSON.stringify({ waiting, last: S.rows(S.A, 'merge-abort').at(-1)?.ctx }));
}
{
  // A round that keeps moving is never stalled, however long it takes in all.
  const S = await scene('trow-moving');
  for (let k = 10; k < 16; k++) await S.stamp(S.W, k, 20_000);     // six 20 KB bodies: several frames
  const held = [];
  let through = false;
  S.fab.tap = (j) => { if (j.type === 'pubsub:pullup' && !through) { held.push(j); return null; } return j; };
  S.A.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon');
  await S.fab.settle();
  let steps = 0;
  while (held.length && steps < 40) {                              // the first pull binds the round at once (an unanswered OFFER has its own 10 s bound); every later pull is delivered 20 s after it was sent
    const j = held.shift(); steps++;
    S.fab.clock += steps === 1 ? 1_000 : 20_000; S.A.am._mergeSweep(S.fab.clock); S.B.am._mergeSweep(S.fab.clock);
    through = true; S.fab.queue.push(j); through = false;
    await S.fab.settle();
  }
  const total = 1_000 + (steps - 1) * 20_000;
  check('T5 a round that keeps MOVING is never stalled: several frames, each delivered 20 s after the last, more than 30 s in all. No stalled abort on either side, and it completes: one transfer, every body at the winner',
    steps >= 3 && total > IDLE && S.rows(S.A, 'merge-abort').length === 0 && S.rows(S.B, 'merge-pull-stalled').length === 0 && S.aRole().isRoot === false && S.bRole().isRoot === true && S.transfers() === 1 && S.ids.every((id) => S.bRole().cacheIds.has(id)),
    JSON.stringify({ steps, total, aborts: S.rows(S.A, 'merge-abort').map((l) => l.ctx.why), bStalled: S.rows(S.B, 'merge-pull-stalled').length, aRoot: S.aRole().isRoot, transfers: S.transfers() }));
}

console.log('\n[T2] what is NOT progress (r2; Aster c9ba1ea0 #2, Orion 13bfcfa2 #2 and #3)');
const replay = (node, j) => node.handlers.get(j.type)({ ...j.payload }, { ...j.meta });
{
  // The header is replayed BEFORE any data frame arrived: every data frame is dropped.
  let seen = 0;
  const S = await stalled('trow-dup-header', (j) => j.type === 'pubsub:replayup' && ++seen > 1);
  const corr = S.aRole().merge.gate.corr;
  const header = S.fab.sent.find((j) => j.type === 'pubsub:replayup' && j.payload?.header);
  const p = S.bRole().sync.openPulls.get(corr);
  const before = { progressAt: p.progressAt, cursor: p.cursor, pins: S.bRole().merge.pins.size, pulls: S.B.routed.filter((j) => j.type === 'pubsub:pullup').length };
  S.fab.clock += 28_000;
  await replay(S.B, header); await S.fab.settle();
  const afterDup = { progressAt: p.progressAt, cursor: p.cursor, pins: S.bRole().merge.pins.size, pulls: S.B.routed.filter((j) => j.type === 'pubsub:pullup').length, dup: S.rows(S.B, 'merge-header-duplicate').length, admitted: S.rows(S.B, 'merge-admitted').length };
  await S.sweep(4_000);                                            // +32 s since the one real admission
  const end = { bPulls: S.bRole().sync.openPulls.size, bStalled: S.rows(S.B, 'merge-pull-stalled').length, pins: S.bRole().merge?.pins?.size ?? 0, aAbort: S.rows(S.A, 'merge-abort').at(-1)?.ctx.why, aRoot: S.aRole().isRoot, bRoot: S.bRole().isRoot };
  check('T6 the HEADER replayed at +28 s, before any data frame: admitted ONCE. The duplicate is logged and changes nothing (cursor, progress clock, pins, no second pull). At +32 s W drops its pull and releases its pins in the same sweep in which L aborts (until r2: W admitted it again and held pull and pins until +62 s)',
    !!header && afterDup.dup === 1 && afterDup.admitted === 1 && afterDup.progressAt === before.progressAt && afterDup.cursor === before.cursor && afterDup.pins === before.pins && afterDup.pulls === before.pulls
      && end.bPulls === 0 && end.bStalled === 1 && end.pins === 0 && end.aAbort === 'stalled' && end.aRoot === true && end.bRoot === true, JSON.stringify({ before, afterDup, end }));
}
{
  // The header is replayed AFTER the first data frame: several frames, the round held open by holding each pull.
  const S = await scene('trow-dup-header-late');
  for (let k = 10; k < 16; k++) await S.stamp(S.W, k, 20_000);
  let pulls = 0;
  S.fab.tap = (j) => (j.type === 'pubsub:pullup' && ++pulls > 2 ? null : j);   // the header pull and the first data pull pass; the round then waits
  S.A.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon');
  await S.fab.settle();
  const corr = S.aRole().merge.gate.corr;
  const header = S.fab.sent.find((j) => j.type === 'pubsub:replayup' && j.payload?.header);
  const p = S.bRole().sync.openPulls.get(corr);
  const before = { framesIn: p.framesIn, cursor: p.cursor, progressAt: p.progressAt, held: p.held };
  S.fab.clock += 28_000;
  await replay(S.B, header); await S.fab.settle();
  const after = { framesIn: p.framesIn, cursor: p.cursor, progressAt: p.progressAt, held: p.held, dup: S.rows(S.B, 'merge-header-duplicate').length };
  check('T7 the header replayed AFTER the first data frame: the cursor is NOT reset to the start, the frame count and the progress clock are unchanged',
    before.framesIn >= 1 && before.cursor !== 'h' && after.cursor === before.cursor && after.framesIn === before.framesIn && after.progressAt === before.progressAt && after.dup === 1, JSON.stringify({ before, after }));
  // Orion #3: a frame that says MORE and moves the cursor nowhere.
  const pullsBefore = S.B.routed.filter((j) => j.type === 'pubsub:pullup').length;
  S.fab.clock += 1_000;
  await S.B.handlers.get('pubsub:replayup')({ topicId: idHex(S.Lt.topicId), corr, loserEpoch: 5, cursor: p.cursor, lastCursor: p.cursor, more: true, msgs: [], dels: [], slice: { bodies: [], dels: [] } }, { targetId: S.lId, isTerminal: true, hopCount: 1, fromId: S.aHex });
  await S.B.handlers.get('pubsub:replayup')({ topicId: idHex(S.Lt.topicId), corr, loserEpoch: 5, cursor: p.cursor, lastCursor: null, more: true, msgs: [], dels: [], slice: { bodies: [], dels: [] } }, { targetId: S.lId, isTerminal: true, hopCount: 1, fromId: S.aHex });
  const na = { logged: S.rows(S.B, 'merge-frame-no-advance').length, progressAt: p.progressAt, cursor: p.cursor, framesIn: p.framesIn, pulls: S.B.routed.filter((j) => j.type === 'pubsub:pullup').length - pullsBefore };
  check('T8 a frame that says MORE and does not move the cursor forward (the same cursor, or none): not applied, the progress clock is not reset, and the same cursor is not pulled again (until r2: the clock was reset and W pulled the same cursor for ever)',
    na.logged === 2 && na.progressAt === before.progressAt && na.cursor === before.cursor && na.framesIn === before.framesIn && na.pulls === 0, JSON.stringify(na));
}
{
  // Orion #2: the LAST frame has gone and its answer never comes back. A duplicate of the final pull must not keep L's clock alive.
  const S = await stalled('trow-sealed-export', (j) => j.type === 'pubsub:replayack');
  const corr = S.aRole().merge.gate?.corr;
  const m = S.aRole().sync.openMerges.get(corr);
  const lastPull = S.fab.sent.filter((j) => j.type === 'pubsub:pullup').at(-1);
  const sealed = { gate: !!S.aRole().merge.gate, exportDone: m?.exportDone === true, progressAt: S.aRole().merge.gate?.progressAt };
  const framesBefore = S.A.routed.filter((j) => j.type === 'pubsub:replayup').length;
  S.fab.clock += 28_000;
  await replay(S.A, lastPull); await S.fab.settle();
  const dup = { progressAt: S.aRole().merge.gate?.progressAt, frames: S.A.routed.filter((j) => j.type === 'pubsub:replayup').length - framesBefore, why: S.rows(S.A, 'merge-cursor-invalid').at(-1)?.ctx.why };
  await S.sweep(4_000);
  const end = { abort: S.rows(S.A, 'merge-abort').at(-1)?.ctx, aRoot: S.aRole().isRoot, gate: !!S.aRole().merge.gate };
  check('T9 the export is SEALED once its last frame has gone: a duplicate of the final pull at +28 s is answered with nothing and does not reset L\'s clock (until r2: an empty frame, and the clock alive to the 194.5 s bound). At +32 s L aborts as stalled and keeps its root',
    sealed.gate && sealed.exportDone && dup.progressAt === sealed.progressAt && dup.frames === 0 && dup.why === 'export-done' && end.abort?.why === 'stalled' && end.abort.idleMs < OUTER && end.aRoot === true && end.gate === false, JSON.stringify({ sealed, dup, end }));
}
{
  // The stall backoff counts CONSECUTIVE stalls only.
  const S = await stalled('trow-stall-scope', (j) => j.type === 'pubsub:replayup');
  await S.sweep(IDLE + 1_000);
  const one = S.aRole().merge.stall?.n;
  // The winner then ANSWERS an offer (it is told not-root): the link works, the count is cleared.
  S.fab.tap = null; S.fab.clock = S.aRole().merge.stall.until + 1;
  S.bRole().isRoot = false;                                        // B is no root when the next offer arrives
  S.A.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon'); await S.fab.settle();
  const cleared = { stall: S.aRole().merge.stall, refused: S.rows(S.A, 'merge-refused').at(-1)?.ctx.why };
  // And a stall long past is not counted with a new one.
  const T2 = await stalled('trow-stall-aged', (j) => j.type === 'pubsub:replayup');
  await T2.sweep(IDLE + 1_000);
  T2.fab.clock += 3 * 3_600_000;
  T2.A.am._mergeCandidate(T2.Lt.topicId, T2.bHex, 6, 'beacon'); await T2.fab.settle();
  await T2.sweep(IDLE + 1_000);
  const aged = { n: T2.aRole().merge.stall?.n, waitMs: T2.aRole().merge.stall.until - T2.fab.clock };
  check('T10 the stall backoff counts CONSECUTIVE stalls: an answer from that winner (here not-root) clears it, and a stall three hours after the last starts again at 15 s',
    one === 1 && cleared.stall === null && cleared.refused === 'not-root' && aged.n === 1 && aged.waitMs === 15_000, JSON.stringify({ one, cleared, aged }));
}

console.log('\n[M] what the measurement reads (r7; Aster 1e74603f, Orion 32c3799f)');
{
  // A several-frame hand-over, each pull delivered 7 s after the last, with a sweep every 5 s.
  const S = await scene('trow-m-rows');
  for (let k = 10; k < 16; k++) await S.stamp(S.W, k, 20_000);
  const held = []; let through = false;
  S.fab.tap = (j) => { if (j.type === 'pubsub:pullup' && !through) { held.push(j); return null; } return j; };
  S.A.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon');
  await S.fab.settle();
  let steps = 0;
  while (held.length && steps < 40) {
    const j = held.shift(); steps++;
    S.fab.clock += steps === 1 ? 1_000 : 7_000; S.A.am._mergeSweep(S.fab.clock); S.B.am._mergeSweep(S.fab.clock);
    through = true; S.fab.queue.push(j); through = false;
    await S.fab.settle();
  }
  const sent = S.rows(S.A, 'merge-frame'), applied = S.rows(S.B, 'merge-frame-applied'), sweepL = S.rows(S.A, 'merge-sweep'), sweepW = S.rows(S.B, 'merge-sweep');
  const info = (n, ev) => n.logs.filter((l) => l.ev === `pubsub:${ev}`).every((l) => l.lvl === 'info');
  check('M1 a several-frame hand-over leaves, at INFO level: one merge-frame row per frame at the sender and one merge-frame-applied row per frame at the winner, each with its own time and the wait before it; and one merge-sweep row per open round per sweep at EACH end, with the sweep\'s time, the last progress it read and the idle time it compared with the 30 s bound',
    sent.length >= 3 && applied.length === sent.length && info(S.A, 'merge-frame') && info(S.B, 'merge-frame-applied') && info(S.A, 'merge-sweep') && info(S.B, 'merge-sweep')
      && applied.every((l, i) => l.ctx.n === i + 1 && Number.isFinite(l.ctx.at) && Number.isFinite(l.ctx.sincePrevMs)) && applied.slice(1).every((l) => l.ctx.sincePrevMs === 7_000)
      && sweepL.length >= 2 && sweepL.every((l) => l.ctx.side === 'loser' && l.ctx.boundMs === 30_000 && l.ctx.idleMs === l.ctx.at - l.ctx.progressAt)
      && sweepW.length >= 2 && sweepW.every((l) => l.ctx.side === 'winner' && l.ctx.idleMs === l.ctx.at - l.ctx.progressAt) && applied.at(-1).ctx.more === false,
    JSON.stringify({ sent: sent.length, applied: applied.map((l) => [l.ctx.n, l.ctx.sincePrevMs, l.ctx.more]), sweepL: sweepL.length, sweepW: sweepW.length }));
  // THE SWEEP'S PHASE (Aster): the same 31 s gap is ended when a sweep falls at 30 s or later and survives when the sweeps fall at 29 s and 34 s.
  const phase = async (name, sweepsAt) => {
    const P = await scene(name);
    for (let k = 10; k < 16; k++) await P.stamp(P.W, k, 20_000);
    const hold = []; let pass = false;
    P.fab.tap = (j) => { if (j.type === 'pubsub:pullup' && !pass) { hold.push(j); return null; } return j; };
    P.A.am._mergeCandidate(P.Lt.topicId, P.bHex, 6, 'beacon'); await P.fab.settle();
    const deliver = async () => { const j = hold.shift(); pass = true; P.fab.queue.push(j); pass = false; await P.fab.settle(); };
    P.fab.clock += 1_000; await deliver();                         // the header pull
    P.fab.clock += 1_000; await deliver();                         // data frame 1: the last progress before the gap
    const t0 = P.fab.clock;
    for (const s of sweepsAt) { P.fab.clock = t0 + s; P.A.am._mergeSweep(P.fab.clock); P.B.am._mergeSweep(P.fab.clock); await P.fab.settle(); }
    P.fab.clock = t0 + 31_000;                                     // the next pull arrives 31 s after the last progress
    while (hold.length) await deliver();
    return { aRoot: P.aRole().isRoot, bRoot: P.bRole().isRoot, stalled: P.rows(P.A, 'merge-abort').filter((l) => l.ctx.why === 'stalled').length, steps: P.rows(P.A, 'merge-step5').length, lastIdle: P.rows(P.A, 'merge-sweep').at(-1)?.ctx.idleMs };
  };
  const cut = await phase('trow-m-phase-30', [30_000]);
  const kept = await phase('trow-m-phase-29', [29_000]);
  check('M2 the sweep\'s PHASE decides a 31 s gap: with a sweep at 30 s the round is ended as stalled and the old root keeps the root; with the sweep at 29 s (the next would fall at 34 s) the same gap completes and the root moves once. The merge-sweep row records the idle time each sweep saw (30,000 and 29,000 ms), which is what a measurement must report beside any gap',
    cut.stalled === 1 && cut.aRoot === true && cut.steps === 0 && cut.lastIdle === 30_000 && kept.stalled === 0 && kept.aRoot === false && kept.bRoot === true && kept.steps === 1 && kept.lastIdle === 29_000,
    JSON.stringify({ cut, kept }));
}

console.log(`\nfence_two_roots_one_winner: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
