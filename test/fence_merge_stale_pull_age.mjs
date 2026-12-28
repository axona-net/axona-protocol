#!/usr/bin/env node
// =====================================================================
// fence_merge_stale_pull_age.mjs — A PULL FOR A ROUND THE LOSER CLOSED
// LONG AGO IS STALE, HOWEVER MANY ROUNDS CAME SINCE.
//
// Production, 2026-12-24 (#council, two relays on one host): a loser
// offered every 14 to 30 s, timed each offer out, and 17 to 86 minutes
// later received the winner's PULLUP for one of those rounds. It cut,
// built its export and gated for 194.5 s on a round the winner had given
// up. _mergeCloseCorr keeps the last 64 closed round ids, and
// _mergeAnswerPull, finding no record of a round, opened one whenever the
// requester's claim won. Checks 3 and 4 were red on v4.175.0 and 7c0c3fc
// (Aster reproduced the 0 / 63 / 64 / 65 boundary, council 9787c658).
//
// THE RULE NOW: a round id carries the time its offer was made, on the
// offerer's own clock. With no record of a round, a pull whose id is older
// than MERGE_OFFER_TIMEOUT_MS is stale: that offer has been closed by the
// sweep, or forgotten and expired. The 64-entry set stays as the fast path.
//
// The run (cutover on, manual clock): L root with bodies offers to W; the
// offer times out; N further offers each time out; then W's PULLUP for the
// FIRST round arrives.
//   1  N = 0    refused as closed-corr, no cut
//   2  N = 63   refused as closed-corr, no cut
//   3  N = 64   refused as closed-corr BY AGE (the id has left the set)
//   4  N = 65   the same
//   5  KEPT APART (fence_merge_stale_round check 6): a PULLUP under a round
//      id with NO TIME in it, from a closer node at a higher epoch, opens a
//      record and binds, as before.
//   6  THE BOUNDARY, record forgotten and the set emptied: at exactly the
//      offer window the pull binds; one millisecond later it is stale by age
//   7  A ROUND ID FROM THE FUTURE: stamped ahead of this clock by more than
//      the clock allowance, stale; inside the allowance, it binds
//   8  THE ID ITSELF: the offer's id reads back the offer's millisecond; an
//      id without the suffix reads back null
// MUTANT (run by hand, restore after): delete the `issuedAt` block in
// _mergeAnswerPull -> 3, 4, 6 and 7 fail.
// Run: node test/fence_merge_stale_pull_age.mjs
// =====================================================================
import { realTopic, makeManagerAt, rootWithBodies, log, idHex, settle } from './lib/mergeFixture.mjs';
import { MERGE_OFFER_TIMEOUT_MS, FUTURE_TOLERANCE_MS } from '../src/pubsub/constants.js';
import { corrIssuedAt } from '../src/pubsub/mergeMachine.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
console.log('fence_merge_stale_pull_age: a pull for a round closed long ago is stale by the age of its round id');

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
    staleWhy: stale.map((l) => l.ctx.why), byAge: stale.some((l) => l.ctx.by === 'age'), cut: log(ctx, 'merge-cut').length - before.cut, bound: role.sync.openMerges.get(corr)?.state ?? null, gated: !!role.merge?.gate, isRoot: role.isRoot === true,
    sinceOfferMs: ctx.clock.t - offeredAt, sinceCloseMs: ctx.clock.t - closedAt };
}
const refused = (r) => r.cut === 0 && r.gated === false && r.staleWhy.includes('closed-corr') && r.isRoot;
for (const [i, N] of [[1, 0], [2, 63]]) {
  const r = await run(N);
  check(`${i} N = ${N}: the pull for the first round, ${N} timed-out offers later, is refused as closed-corr; no cut, no gate, L still root`, r.offersMade === N + 1 && r.timeouts === N + 1 && refused(r), JSON.stringify(r));
}
for (const [i, N] of [[3, 64], [4, 65]]) {
  const r = await run(N);
  check(`${i} N = ${N}: the round id has LEFT the 64-entry set (64 held, this one not among them) and the pull is still refused as closed-corr, BY AGE: offered ${Math.round(r.sinceOfferMs / 1000)} s and closed ${Math.round(r.sinceCloseMs / 1000)} s of fixture clock ago. No cut, no record, no gate, L still root`, r.offersMade === N + 1 && refused(r) && r.byAge === true && r.stillKnownClosed === false && r.closed === 64 && r.bound === null,
    'observed: ' + JSON.stringify({ stillKnownClosed: r.stillKnownClosed, closed: r.closed, staleWhy: r.staleWhy, byAge: r.byAge, cut: r.cut, bound: r.bound, gated: r.gated }));
}
{ // 5: the case that must stay as it is
  const ctx = makeManagerAt(L.self, { extra: { cutover: true } });
  const { role } = await rootWithBodies(ctx, L, 2);
  const timing = (await (async () => { ctx.am._mergeCandidate(L.topicId, idHex(L.near), 3, 'verify-closer'); await settle(); return offers(ctx)[0].payload.timing; })());
  const fresh = 'abababababababababababababababab';                     // a round id L never issued, with no time in it
  ctx.am._onPullUp({ topicId: idHex(L.topicId), corr: fresh, parentId: idHex(L.near2), winnerEpoch: 9, cursor: null, sinceHw: 0, timing }, meta(ctx, L.near2));
  await settle();
  check('5 KEPT APART: a pull under a round id with NO TIME in it, from a closer node at a higher epoch, still opens a record and binds (the trigger reached W first). An id that cannot be dated is not refused for its age', corrIssuedAt(fresh) === null && log(ctx, 'merge-cut').length === 1 && role.sync.openMerges.get(fresh)?.state === 'bound',
    JSON.stringify({ cut: log(ctx, 'merge-cut').length, state: role.sync.openMerges.get(fresh)?.state ?? null, stale: log(ctx, 'merge-stale').map((l) => l.ctx.why) }));
}
// One offer; then L FORGETS the round entirely (no record, nothing in the closed set), the clock moves by `dt`, and W's pull arrives.
async function forgotten(dt) {
  const ctx = makeManagerAt(L.self, { extra: { cutover: true } });
  const { role } = await rootWithBodies(ctx, L, 2);
  ctx.am._mergeCandidate(L.topicId, idHex(L.near), 3, 'verify-closer'); await settle();
  const o = offers(ctx)[0]; const corr = o.payload.corr; const at = ctx.clock.t;
  role.sync.openMerges.delete(corr); role.merge.closedCorrs?.clear(); if (role.merge.candidate) role.merge.candidate = null;
  ctx.clock.t = at + dt;
  ctx.am._onPullUp({ topicId: idHex(L.topicId), corr, parentId: idHex(L.near), winnerEpoch: 3, cursor: null, sinceHw: 0, timing: o.payload.timing }, meta(ctx, L.near));
  await settle();
  const stale = log(ctx, 'merge-stale');
  return { dt, stamp: corrIssuedAt(corr), at, corr, cut: log(ctx, 'merge-cut').length, state: role.sync.openMerges.get(corr)?.state ?? null, why: stale.map((l) => l.ctx.why), byAge: stale.some((l) => l.ctx.by === 'age'), ageMs: stale.find((l) => l.ctx.by === 'age')?.ctx.ageMs ?? null, isRoot: role.isRoot === true };
}
{ // 6: the boundary
  const before = await forgotten(MERGE_OFFER_TIMEOUT_MS - 1), past = await forgotten(MERGE_OFFER_TIMEOUT_MS), prompt = await forgotten(200);
  check(`6 THE BOUNDARY, WITH THE ROUND FORGOTTEN: L holds no record of its offer and nothing in the closed set. A pull 200 ms after the offer binds, and so does one at ${MERGE_OFFER_TIMEOUT_MS - 1} ms (forgotten is not expired). At exactly ${MERGE_OFFER_TIMEOUT_MS} ms, the age at which the sweep closes an offer, it is stale as closed-corr by age, with the age in the row, no cut, no record, L still root`,
    prompt.cut === 1 && prompt.state === 'bound' && before.cut === 1 && before.state === 'bound' && past.cut === 0 && past.state === null && past.byAge === true && past.ageMs === MERGE_OFFER_TIMEOUT_MS && past.why.includes('closed-corr') && past.isRoot,
    JSON.stringify({ prompt: [prompt.cut, prompt.state, prompt.why], before: [before.cut, before.state, before.why], past: [past.cut, past.state, past.why, past.ageMs] }));
}
{ // 7: the clock went back
  const far = await forgotten(-(FUTURE_TOLERANCE_MS + 1)), near = await forgotten(-FUTURE_TOLERANCE_MS);
  check('7 A ROUND ID FROM THE FUTURE: after L\'s clock steps back by more than the clock allowance, its own offer\'s id is stamped ahead of now and a pull under it, with the round forgotten, is stale by age. Stepped back by exactly the allowance, it binds',
    far.cut === 0 && far.state === null && far.byAge === true && far.ageMs === -(FUTURE_TOLERANCE_MS + 1) && near.cut === 1 && near.state === 'bound', JSON.stringify({ far: [far.cut, far.state, far.why, far.ageMs], near: [near.cut, near.state, near.why] }));
}
{ // 8: the id
  const r = await forgotten(1);
  check('8 THE ID ITSELF: an offer\'s round id is 32 hex, a dash and the offer\'s millisecond in base 36, and reads back that millisecond. Ids without the suffix, with a malformed one, or that are not strings read back null',
    /^[0-9a-f]{32}-[0-9a-z]+$/.test(r.corr) && r.stamp === r.at && corrIssuedAt('abababababababababababababababab') === null && corrIssuedAt('abababababababababababababababab-') === null && corrIssuedAt('abababababababababababababababab-ZZ') === null && corrIssuedAt('xyz-1') === null && corrIssuedAt(null) === null && corrIssuedAt(undefined) === null,
    JSON.stringify({ corrShape: r.corr.replace(/[0-9a-f]{32}/, '<32hex>'), stamp: r.stamp, at: r.at }));
}
console.log(`\nfence_merge_stale_pull_age: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
