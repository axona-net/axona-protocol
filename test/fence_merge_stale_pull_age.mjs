#!/usr/bin/env node
// =====================================================================
// fence_merge_stale_pull_age.mjs — A PULL FOR A ROUND THE LOSER CLOSED
// LONG AGO. NOT a fix and NOT a contract: checks 1 and 2 hold today;
// checks 3 and 4 are RED today and are here to show the defect.
//
// Production, 2026-12-24 (#council, two relays on one host): a loser
// offered every 14 to 30 s, timed each offer out, and 17 to 86 minutes
// later received the winner's PULLUP for one of those rounds. It cut,
// built its export and gated for 194.5 s on a round the winner had given
// up. Read in mergeMachine.js: _mergeCloseCorr keeps the last 64 closed
// round ids, and _mergeAnswerPull, finding no record of a round, opens one
// whenever the requester's claim wins.
//
// The run (cutover on, manual clock): L root with bodies offers to W; the
// offer times out; N further offers each time out; then W's PULLUP for the
// FIRST round arrives.
//   1  N = 0   refused as closed-corr, no cut
//   2  N = 63  refused as closed-corr, no cut
//   3  N = 64  TODAY: cut, bound, gated          (wanted: refused)
//   4  N = 65  TODAY: cut, bound, gated          (wanted: refused)
//   5  KEPT APART (fence_merge_stale_round check 6): a PULLUP under a round
//      id L has NEVER issued, from a closer node at a higher epoch, opens a
//      record and binds. That case is fresh, and this file does not ask
//      for it to change. A round L issued and closed is not that case.
//
// Aster reproduced the 0 / 63 / 64 / 65 boundary on v4.175.0 and 7c0c3fc
// (council 9787c658). This is the independent run.
// Run: node test/fence_merge_stale_pull_age.mjs      (exit 1 today)
// =====================================================================
import { realTopic, makeManagerAt, rootWithBodies, log, idHex, settle } from './lib/mergeFixture.mjs';
import { MERGE_OFFER_TIMEOUT_MS } from '../src/pubsub/constants.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
console.log('fence_merge_stale_pull_age: a pull for a round closed long ago (checks 3 and 4 are RED today: the defect)');

const L = await realTopic('stale-pull-age');
const meta = (ctx, from) => ({ targetId: ctx.self, isTerminal: true, hopCount: 1, fromId: idHex(from) });
const offers = (ctx) => ctx.routed.filter((r) => r.type === 'pubsub:mergeoffer');

/** One offer to W, left unanswered until the sweep closes it. Returns the offer frame. */
async function offerAndTimeOut(ctx, epoch) {
  const n0 = offers(ctx).length;
  ctx.am._mergeCandidate(L.topicId, idHex(L.near), epoch, 'verify-closer');
  await settle();
  const o = offers(ctx)[n0];
  if (!o) throw new Error('setup: no offer was routed (offers so far ' + n0 + ')');
  ctx.clock.t += MERGE_OFFER_TIMEOUT_MS + 1;
  ctx.am._mergeSweep(ctx.clock.t);
  await settle();
  return o;
}
async function run(N) {
  const ctx = makeManagerAt(L.self, { extra: { cutover: true } });
  const { role } = await rootWithBodies(ctx, L, 2);
  const offeredAt = ctx.clock.t;
  const first = await offerAndTimeOut(ctx, 3);
  const closedAt = ctx.clock.t;                                        // the sweep that timed the FIRST offer out closed its round here
  for (let i = 0; i < N; i++) await offerAndTimeOut(ctx, 3);
  const corr = first.payload.corr;
  const before = { stale: log(ctx, 'merge-stale').length, cut: log(ctx, 'merge-cut').length };
  ctx.am._onPullUp({ topicId: idHex(L.topicId), corr, parentId: idHex(L.near), winnerEpoch: 3, cursor: null, sinceHw: 0, timing: first.payload.timing }, meta(ctx, L.near));
  await settle();
  const stale = log(ctx, 'merge-stale').slice(before.stale);
  return { N, offersMade: offers(ctx).length, timeouts: log(ctx, 'merge-offer-timeout').length, closed: role.merge?.closedCorrs?.size ?? 0, stillKnownClosed: role.merge?.closedCorrs?.has(corr) === true,
    staleWhy: stale.map((l) => l.ctx.why), cut: log(ctx, 'merge-cut').length - before.cut, bound: role.sync.openMerges.get(corr)?.state ?? null, gated: !!role.merge?.gate, isRoot: role.isRoot === true,
    sinceOfferMs: ctx.clock.t - offeredAt, sinceCloseMs: ctx.clock.t - closedAt };
}
const refused = (r) => r.cut === 0 && r.gated === false && r.staleWhy.includes('closed-corr') && r.isRoot;
for (const [i, N] of [[1, 0], [2, 63]]) {
  const r = await run(N);
  check(`${i} N = ${N}: the pull for the first round, ${N} timed-out offers later, is refused as closed-corr; no cut, no gate, L still root`, r.offersMade === N + 1 && r.timeouts === N + 1 && refused(r), JSON.stringify(r));
}
for (const [i, N] of [[3, 64], [4, 65]]) {
  const r = await run(N);
  check(`${i} N = ${N}: WANTED refused. TODAY (the defect) the round id has left the 64-entry memory, the pull is taken as a fresh one, and L cuts, binds and gates on a round it offered ${Math.round(r.sinceOfferMs / 1000)} s and CLOSED ${Math.round(r.sinceCloseMs / 1000)} s of fixture clock ago`, r.offersMade === N + 1 && refused(r),
    'observed: ' + JSON.stringify({ stillKnownClosed: r.stillKnownClosed, closed: r.closed, staleWhy: r.staleWhy, cut: r.cut, bound: r.bound, gated: r.gated }));
}
{ // 5: the case that must stay as it is
  const ctx = makeManagerAt(L.self, { extra: { cutover: true } });
  const { role } = await rootWithBodies(ctx, L, 2);
  const timing = (await (async () => { ctx.am._mergeCandidate(L.topicId, idHex(L.near), 3, 'verify-closer'); await settle(); return offers(ctx)[0].payload.timing; })());
  const fresh = 'abababababababababababababababab';                     // a round id L never issued
  ctx.am._onPullUp({ topicId: idHex(L.topicId), corr: fresh, parentId: idHex(L.near2), winnerEpoch: 9, cursor: null, sinceHw: 0, timing }, meta(ctx, L.near2));
  await settle();
  check('5 KEPT APART: a pull under a round id L NEVER issued, from a closer node at a higher epoch, still opens a record and binds (the trigger reached W first). Fresh is not expired', log(ctx, 'merge-cut').length === 1 && role.sync.openMerges.get(fresh)?.state === 'bound',
    JSON.stringify({ cut: log(ctx, 'merge-cut').length, state: role.sync.openMerges.get(fresh)?.state ?? null, stale: log(ctx, 'merge-stale').map((l) => l.ctx.why) }));
}
console.log(`\nfence_merge_stale_pull_age: ${passed} passed, ${failed} failed  (3 and 4 red is the defect shown, not a regression)`);
process.exit(failed ? 1 : 0);
