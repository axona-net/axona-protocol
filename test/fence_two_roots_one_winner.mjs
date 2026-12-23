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
//   [W] a write and a delete arriving at the node that yielded reach the root.
//   [D] a real departure of the winner: held out one hold, never longer.
//   [T] the stall clock: a bound round with no validated forward progress for
//       MERGE_IDLE_MS ends there, not at the 194.5 s outer bound; a duplicate
//       cursor is not progress; the retry backs off and takes a fresh round id;
//       a deferred or a moving round is left alone.
// Run: node test/fence_two_roots_one_winner.mjs
// =====================================================================
import { splitScene, idHex } from './lib/mergeFixture.mjs';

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

console.log(`\nfence_two_roots_one_winner: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
