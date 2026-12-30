#!/usr/bin/env node
// =====================================================================
// fence_merge_complete_commit.mjs — W CLOSES A ROUND ONLY WHEN IT HAS
// DONE EVERYTHING THE CLOSE CLAIMS.
//
// Republish r8 (Orion b29d1519, Aster 4f0c0e47 and 9c73c1d8).
//
// MERGE_CLOSED tells L its export is safe at W and L may let go. Before
// this change W routed it before it had (a) taken the root, when W was
// staging, and (b) installed the later publications it had staged.
//
//   A  a staged W takes the root BEFORE it closes; the close carries the
//      epoch the round was validated at, so L accepts it;
//   B  a refused promotion: NO close, L keeps its export pinned;
//   C  a staged replacement that cannot be installed (another round holds
//      the id): NO close, nothing installed, nothing passed down; when the
//      hold goes, L's merge-bearing SUB again completes: both installed,
//      one close, each passed down once;
//   D  an id W no longer holds at completion: covered by a deletion it is
//      left deleted and the round closes; missing with no deletion it is
//      installed from the staged copy.
//
// Run: node test/fence_merge_complete_commit.mjs
// =====================================================================
import { splitScene, realTopic, Fabric, freshId, idHex, author } from './lib/mergeFixture.mjs';
import { buildEnvelope } from '../src/pubsub/envelope.js';
import { buildRefresh } from '../src/pubsub/refresh.js';
import { makeRole } from '../src/pubsub/rootClaim.js';
import { ROOT_VERIFY_FIRST_MS, MERGE_RETENTION_MS, T as PT } from '../src/pubsub/constants.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const entry = (role, id) => role.cache.filter((c) => c.msgId === id);
const evs = (n) => n.logs.map((l) => l.ev.replace('pubsub:', ''));
const closedSent = (n) => n.routed.filter((r) => r.type === PT.MERGE_CLOSED);

console.log('fence_merge_complete_commit: the close follows the promotion and the commit');

// A role-less closer node W and a root L (3b): W stages, then takes the root.
async function stagedScene(name, extra = {}) {
  const Lt = await realTopic(name);
  const fab = new Fabric();
  const a = await freshId(), b = await freshId();
  const [wId, lId] = ((a ^ Lt.topicId) < (b ^ Lt.topicId)) ? [a, b] : [b, a];
  const W = fab.addNode(wId, { cutover: true, ...extra }); const L = fab.addNode(lId, { cutover: true, ...extra });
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

// Two roots; W holds 7 and 8, L holds later publications of both. The switch on.
async function adoptScene(name, atCompletion) {
  const S = await splitScene(name, { wOpts: { republishRefresh: true }, lOpts: { republishRefresh: true } });
  await S.stamp(S.W, 1);
  const x7 = await S.stamp(S.W, 7), x8 = await S.stamp(S.W, 8);
  await S.stamp(S.Ln, 7, 0, { refresh: true }); await S.stamp(S.Ln, 8, 0, { refresh: true }); await S.stamp(S.Ln, 2);   // v0.7: L took a named refresh of each
  const l = { 7: entry(S.lRole, x7)[0].json, 8: entry(S.lRole, x8)[0].json }, w = { 7: entry(S.wRole, x7)[0].json, 8: entry(S.wRole, x8)[0].json };
  const fan = { [x7]: 0, [x8]: 0 };
  const f0 = S.W.am._fanout.bind(S.W.am);
  S.W.am._fanout = (role, msg, ...r) => { if (msg?.msgId in fan) fan[msg.msgId]++; return f0(role, msg, ...r); };
  let subJob = null;
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.merge && !subJob) { subJob = j; atCompletion(S, { x7, x8 }); } return j; };
  await S.trigger();
  return { S, x7, x8, l, w, fan, subJob: () => subJob };
}

{ // C — another round holds the id at completion: withheld; then retried
  const { S, x7, x8, l, w, fan, subJob } = await adoptScene('complete-commit-c', (S) => { S.wRole.sync.openMerges = new Map([['other-round', { state: 'offered' }]]); });
  check('C a competing round holds: NO close', closedSent(S.W).length === 0, String(closedSent(S.W).length));
  check('C nothing installed and nothing passed down', entry(S.wRole, x7)[0]?.json === w[7] && entry(S.wRole, x8)[0]?.json === w[8] && fan[x7] === 0 && fan[x8] === 0, JSON.stringify({ fan: Object.values(fan) }));
  check('C L has not closed', !evs(S.Ln).includes('merge-closed'));
  S.wRole.sync.openMerges = new Map();
  const j = subJob();
  if (j) { await S.W.handlers.get('pubsub:sub')(j.payload, j.meta); await S.fab.settle(); }
  check('C the hold gone, L\'s merge-bearing SUB again: ONE close, L closed', closedSent(S.W).length === 1 && evs(S.Ln).includes('merge-closed'), JSON.stringify({ sent: closedSent(S.W).length }));
  check('C both later publications installed, one entry each, each passed down once', entry(S.wRole, x7).length === 1 && entry(S.wRole, x8).length === 1 && entry(S.wRole, x7)[0].json === l[7] && entry(S.wRole, x8)[0].json === l[8] && fan[x7] === 1 && fan[x8] === 1, JSON.stringify({ fan: Object.values(fan) }));
}
{ // D1 — the id was DELETED at W meanwhile (a tombstone covers it): left deleted, the round closes
  const { S, x7, x8, l, fan } = await adoptScene('complete-commit-d1', (S, { x8 }) => {
    const i = S.wRole.cache.findIndex((c) => c.msgId === x8); const [old] = S.wRole.cache.splice(i, 1); S.wRole.cacheIds.delete(x8); S.wRole.cacheBytes -= old.bytes;
    S.wRole.tombstones.set(x8, { exp: S.fab.clock + 60_000, killTs: S.fab.clock, signer: null, seq: 99 });
  });
  check('D1 a covered deletion: the round closes', closedSent(S.W).length === 1 && evs(S.Ln).includes('merge-closed'), String(closedSent(S.W).length));
  check('D1 the deleted id stays deleted; the other is installed', entry(S.wRole, x8).length === 0 && fan[x8] === 0 && entry(S.wRole, x7)[0]?.json === l[7] && fan[x7] === 1, JSON.stringify({ n8: entry(S.wRole, x8).length, fan: Object.values(fan) }));
}
{ // D2 — the id is MISSING at W with no deletion: installed from the staged copy
  const { S, x7, x8, l, fan } = await adoptScene('complete-commit-d2', (S, { x8 }) => {
    const i = S.wRole.cache.findIndex((c) => c.msgId === x8); const [old] = S.wRole.cache.splice(i, 1); S.wRole.cacheIds.delete(x8); S.wRole.cacheBytes -= old.bytes;
  });
  check('D2 an unexplained missing id: the round closes', closedSent(S.W).length === 1 && evs(S.Ln).includes('merge-closed'), String(closedSent(S.W).length));
  check('D2 W holds L\'s later publication of it, one entry, passed down once', entry(S.wRole, x8).length === 1 && entry(S.wRole, x8)[0].json === l[8] && fan[x8] === 1 && entry(S.wRole, x7)[0]?.json === l[7], JSON.stringify({ n8: entry(S.wRole, x8).length, fan: Object.values(fan) }));
  check('D2 W\'s byte count is that of its entries', S.wRole.cacheBytes === S.wRole.cache.reduce((t, c) => t + c.bytes, 0));
}

// r11 (Aster 6bc38555): COMPLETE-BATCH COVERAGE AT THE FINAL INSTALL. A staged batch is installed WHOLE or not
// at all. A cache refusal or a cut change found at the install withholds the close: nothing of the batch is
// left behind, nothing is shown, the round's record and pins stay, and L's next merge-bearing SUB completes it.
const state = (S, x7, x8) => ({ j7: entry(S.wRole, x7)[0]?.json, j8: entry(S.wRole, x8)[0]?.json, t7: entry(S.wRole, x7)[0]?.publishTs, t8: entry(S.wRole, x8)[0]?.publishTs, n7: entry(S.wRole, x7).length, n8: entry(S.wRole, x8).length, lastTs: S.wRole.lastTs, seq: S.wRole.seq, bytes: S.wRole.cacheBytes, n: S.wRole.cache.length });
const withheld = (S, tag, x7, x8, before, fan) => {
  const now = state(S, x7, x8);
  check(`${tag} NO close; the round did not complete`, closedSent(S.W).length === 0 && !evs(S.W).includes('merge-complete') && evs(S.W).includes('merge-complete-withheld'), JSON.stringify({ sent: closedSent(S.W).length, w: evs(S.W).filter((x) => /merge-complete/.test(x)) }));
  check(`${tag} NOTHING of the batch is left: both ids at W's own copies and stamps, the counters where they were`, JSON.stringify(now) === JSON.stringify(before), JSON.stringify({ before, now }));
  check(`${tag} nothing was passed down`, fan[x7] === 0 && fan[x8] === 0, JSON.stringify(Object.values(fan)));
  check(`${tag} W's byte count is that of its entries`, S.wRole.cacheBytes === S.wRole.cache.reduce((t, c) => t + c.bytes, 0));
  const p = [...S.wRole.sync.openPulls.values()][0];
  check(`${tag} the round's record stands: the pull is open, acked, its staged copies and its pins kept`, S.wRole.sync.openPulls.size === 1 && p?.state === 'acked' && p?.staged?.size === 2 && [x7, x8].every((id) => S.wRole.merge?.pins?.has(id)), JSON.stringify({ pulls: S.wRole.sync.openPulls.size, state: p?.state, staged: p?.staged?.size, pins: [x7, x8].map((id) => !!S.wRole.merge?.pins?.has(id)) }));
  check(`${tag} L has not closed and still holds what it exported`, !evs(S.Ln).includes('merge-closed') && !!S.lRole.merge?.completing && S.lRole.cacheIds.has(x7) && S.lRole.cacheIds.has(x8));
};
const completes = async (S, tag, x7, x8, l, fan, subJob) => {
  const j = subJob();
  if (j) { await S.W.handlers.get('pubsub:sub')(j.payload, j.meta); await S.fab.settle(); }
  check(`${tag} L's merge-bearing SUB again: ONE close, L closed`, closedSent(S.W).length === 1 && evs(S.Ln).includes('merge-closed') && !S.lRole.merge?.completing, JSON.stringify({ sent: closedSent(S.W).length }));
  check(`${tag} the WHOLE batch installed: one entry each, L's publications, each passed down once`, entry(S.wRole, x7).length === 1 && entry(S.wRole, x8).length === 1 && entry(S.wRole, x7)[0].json === l[7] && entry(S.wRole, x8)[0].json === l[8] && fan[x7] === 1 && fan[x8] === 1, JSON.stringify({ fan: Object.values(fan) }));
  check(`${tag} the round's record is gone and its pins released`, S.wRole.sync.openPulls.size === 0 && ![x7, x8].some((id) => S.wRole.merge?.pins?.has(id)));
};
{ // E — the cache REFUSES the second entry of the batch at the install
  let before = null, refuse = true;
  const { S, x7, x8, l, fan, subJob } = await adoptScene('complete-commit-e', (S, { x7, x8 }) => {
    before = state(S, x7, x8);
    const push0 = S.W.am._cachePush.bind(S.W.am);
    S.W.am._cachePush = (role, e, cut) => ((refuse && e.msgId === x8 && Number.isFinite(e.holdTs)) ? false : push0(role, e, cut));
  });
  withheld(S, 'E', x7, x8, before, fan);
  refuse = false;
  await completes(S, 'E', x7, x8, l, fan, subJob);
}
{ // F — the CUT changes between the preflight and the install
  let before = null, cutGone = false;
  const { S, x7, x8, l, fan, subJob } = await adoptScene('complete-commit-f', (S, { x7, x8 }) => {
    before = state(S, x7, x8);
    const pre0 = S.W.am._mergeStagedBlocked.bind(S.W.am), cut0 = S.W.am._cutHolds.bind(S.W.am);
    let armed = true;
    S.W.am._mergeStagedBlocked = (...a) => { const r = pre0(...a); if (armed) { armed = false; cutGone = true; } return r; };
    S.W.am._cutHolds = (...a) => (cutGone ? false : cut0(...a));
  });
  withheld(S, 'F', x7, x8, before, fan);
  cutGone = false;
  await completes(S, 'F', x7, x8, l, fan, subJob);
}
{ // G — a STAGED W is promoted, then the install is withheld: the retry still completes, at the round's epoch
  const S = await stagedScene('complete-commit-g');
  const ids = [await S.stamp(S.L, 1), await S.stamp(S.L, 2)];
  let once = true, subJob = null;
  const c0 = S.W.am._mergeCommitStaged.bind(S.W.am);
  S.W.am._mergeCommitStaged = (...a) => { if (once) { once = false; return { ok: false, why: 'test-withheld', msgId: ids[0] }; } return c0(...a); };
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.merge && !subJob) subJob = j; return j; };
  await S.trigger();
  const w = S.wr();
  check('G W was promoted and is root; the install was withheld: NO close', !!w?.isRoot && evs(S.W).includes('merge-stage-promoted') && closedSent(S.W).length === 0 && !evs(S.W).includes('merge-complete'), JSON.stringify({ root: !!w?.isRoot, sent: closedSent(S.W).length }));
  check('G the round\'s record stands and L has not closed', w.sync.openPulls.size === 1 && !evs(S.L).includes('merge-closed') && !!S.lRole.merge?.completing);
  if (subJob) { await S.W.handlers.get('pubsub:sub')(subJob.payload, subJob.meta); await S.fab.settle(); }
  const sent = closedSent(S.W);
  check('G L\'s SAME merge-bearing SUB again, after the promotion raised W\'s epoch: it still matches, ONE close', sent.length === 1 && evs(S.W).includes('merge-complete'), JSON.stringify({ sent: sent.length, stale: evs(S.W).filter((x) => x === 'merge-stale').length }));
  check('G the close carries the epoch the round was agreed at, and L accepts it', sent.length === 1 && (sent[0].payload.winnerEpoch | 0) < (w.epoch | 0) && evs(S.L).includes('merge-closed') && !S.lRole.merge?.completing, JSON.stringify({ closed: sent[0]?.payload?.winnerEpoch, epoch: w?.epoch }));
}

// r12 (Aster 974e3516): PROMOTED IS NOT READY. A staged W that took the root and whose install is withheld is
// root inside and nothing outside: no beacon (immediate or periodic), no seat, no replay, no stamp, until the
// batch is in. The matching SUB at the agreed epoch still completes it. Left alone, it recovers by itself.
const beaconsOf = (n, topicHex) => n.routed.filter((r) => r.type === 'pubsub:rootbeacon' && (r.payload?.topics || []).includes(topicHex));
const deliversOf = (n) => n.routed.filter((r) => r.type === 'pubsub:deliver');
for (const mode of ['retry', 'abandon']) {
  const S = await stagedScene('complete-commit-h-' + mode);
  delete S.W.am._announceRoot;                                         // the REAL announcement (the scene stubs it)
  const tHex = idHex(S.Lt.topicId);
  const ids = [await S.stamp(S.L, 1), await S.stamp(S.L, 2)];
  let refusals = mode === 'retry' ? 1 : Infinity, subJob = null;
  const c0 = S.W.am._mergeCommitStaged.bind(S.W.am);
  S.W.am._mergeCommitStaged = (...a) => { if (refusals > 0) { refusals--; return { ok: false, why: 'test-withheld', msgId: ids[0] }; } return c0(...a); };
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.merge && !subJob) subJob = j; return j; };
  await S.trigger();
  const w = S.wr(), tag = `H/${mode}`;
  check(`${tag} W was promoted inside, the install withheld: NO close`, !!w?.isRoot && evs(S.W).includes('merge-stage-promoted') && closedSent(S.W).length === 0, JSON.stringify({ root: !!w?.isRoot, sent: closedSent(S.W).length }));
  check(`${tag} NO beacon names the topic and NOTHING was replayed to anyone`, beaconsOf(S.W, tHex).length === 0 && deliversOf(S.W).length === 0, JSON.stringify({ beacons: beaconsOf(S.W, tHex).length, delivers: deliversOf(S.W).length }));
  S.W.am._emitRootBeacons(); await S.fab.settle();
  check(`${tag} the PERIODIC beacon leaves the topic out too`, beaconsOf(S.W, tHex).length === 0, String(beaconsOf(S.W, tHex).length));
  // an ordinary reader and an ordinary write arrive while it is withheld
  const reader = await freshId();
  await S.W.handlers.get('pubsub:sub')({ topicId: tHex, subscriberId: idHex(reader), since: 0 }, { targetId: S.W.id, isTerminal: true, hopCount: 1, fromId: idHex(reader) }); await S.fab.settle();
  const seqBefore = w.seq, nBefore = w.cache.length;
  { S.fab.clock += 10; const env = await buildEnvelope({ topic: S.Lt.desc, message: { k: 77 }, seq: 77, identity: author, ts: S.fab.clock });
    await S.W.handlers.get('pubsub:pub')({ topicId: tHex, json: JSON.stringify(env) }, { targetId: S.W.id, isTerminal: true, hopCount: 2, fromId: idHex(S.Lt.publisher) }); await S.fab.settle(); }
  check(`${tag} it seats no reader and stamps no write`, !w.subscribers.has(idHex(reader)) && w.seq === seqBefore && w.cache.length === nBefore && deliversOf(S.W).length === 0, JSON.stringify({ seated: w.subscribers.has(idHex(reader)), seq: [seqBefore, w.seq], n: [nBefore, w.cache.length] }));
  if (mode === 'retry') {
    if (subJob) { await S.W.handlers.get('pubsub:sub')(subJob.payload, subJob.meta); await S.fab.settle(); }
    check(`${tag} the matching SUB at the agreed epoch: READY, one close, L closed`, closedSent(S.W).length === 1 && evs(S.W).includes('merge-complete') && evs(S.L).includes('merge-closed') && !w.notReady, JSON.stringify({ sent: closedSent(S.W).length, notReady: !!w.notReady }));
    check(`${tag} and only now is the root announced`, beaconsOf(S.W, tHex).length >= 1, String(beaconsOf(S.W, tHex).length));
  } else {
    S.fab.clock += MERGE_RETENTION_MS + 1000; S.W.am._mergeSweep(S.fab.clock); await S.fab.settle();
    check(`${tag} left alone past the retention bound: the round's record ends and W is an ordinary READY root`, w.sync.openPulls.size === 0 && !w.notReady && !!w.isRoot && evs(S.W).includes('merge-withheld-abandoned'), JSON.stringify({ pulls: w.sync.openPulls.size, notReady: !!w.notReady }));
    check(`${tag} it holds L's bodies, announces, and never sent a close`, ids.every((id) => w.cacheIds.has(id)) && beaconsOf(S.W, tHex).length >= 1 && closedSent(S.W).length === 0, JSON.stringify({ beacons: beaconsOf(S.W, tHex).length }));
  }
}
{ // E2 — the advisory publish counter does not move on a rolled-back install
  let before = null, refuse = true, pubs0 = null;
  const { S, x7, x8 } = await adoptScene('complete-commit-e2', (S, { x7, x8 }) => {
    pubs0 = S.wRole.publishes;
    const push0 = S.W.am._cachePush.bind(S.W.am);
    S.W.am._cachePush = (role, e, cut) => ((refuse && e.msgId === x8 && Number.isFinite(e.holdTs)) ? false : push0(role, e, cut));
  });
  check('E2 a rolled-back install leaves role.publishes where it was', S.wRole.publishes === pubs0, JSON.stringify({ before: pubs0, now: S.wRole.publishes }));
  refuse = false; void before; void x7;
}

// r13 (Aster 443902f5): THE REPAIR RECORD IS NOT THROWN AWAY. A stager that already held an OLDER copy, promoted
// with its install withheld, reaches the retention bound. Both roots' high waters are equal, so ordinary sync
// brings nothing: the staged copy is the only record of L's refresh at W. It is installed then, or retried a
// bounded number of sweeps, and if it never goes in, that is SAID.
for (const mode of ['repaired', 'unresolved']) {
  const S = await stagedScene('complete-commit-i-' + mode, { republishRefresh: true });
  delete S.W.am._announceRoot;
  const tHex = idHex(S.Lt.topicId), tag = `I/${mode}`;
  const wRole0 = makeRole(S.Lt.topicId, false, S.fab.clock); S.W.am.axonRoles.set(S.Lt.topicId, wRole0);   // W is already a non-root holder
  const x7 = await S.stamp(S.L, 7);
  const plain = entry(S.lRole, x7)[0];
  await S.W.am._ingestStamped(wRole0, { json: plain.json, msgId: x7, publishTs: plain.publishTs, seq: plain.seq });
  // L takes a NAMED refresh of 7, then stamps 2
  S.fab.clock += 10;
  const env = await buildEnvelope({ topic: S.Lt.desc, message: { k: 7 }, seq: 7, identity: author, ts: S.fab.clock });
  const req = await buildRefresh({ topicId: tHex, msgId: env.msgId, pubTs: env.ts, pubSeq: env.seq, ts: S.fab.clock, identity: author });
  await S.L.handlers.get('pubsub:pub')({ topicId: tHex, json: JSON.stringify(env), refreshReq: req }, { targetId: S.L.id, isTerminal: true, hopCount: 2, fromId: idHex(S.Lt.publisher) }); await S.fab.settle();
  await S.stamp(S.L, 2);
  const lCopy = entry(S.lRole, x7)[0];
  let refuse = true;
  const c0 = S.W.am._mergeCommitStaged.bind(S.W.am);
  S.W.am._mergeCommitStaged = (role, p, ...r) => ((refuse && p.staged?.size) ? { ok: false, why: 'test-withheld', msgId: x7 } : c0(role, p, ...r));
  const fan = { n: 0 }; const f0 = S.W.am._fanout.bind(S.W.am); S.W.am._fanout = (role, msg, ...r) => { if (msg?.msgId === x7) fan.n++; return f0(role, msg, ...r); };
  await S.trigger();
  const w = S.wr();
  check(`${tag} (setup) L holds the refreshed 7; W was promoted, is not ready, holds the OLD 7 and one staged copy`, lCopy.req?.opId === req.opId && !!w?.isRoot && !!w.notReady && entry(w, x7)[0]?.json === plain.json && [...w.sync.openPulls.values()][0]?.staged?.size === 1, JSON.stringify({ root: !!w?.isRoot, notReady: !!w?.notReady, staged: [...(w?.sync.openPulls.values() || [])][0]?.staged?.size }));
  if (mode === 'repaired') refuse = false;
  S.fab.clock += MERGE_RETENTION_MS + 1000; S.W.am._mergeSweep(S.fab.clock); await S.fab.settle();
  check(`${tag} at the retention bound W is READY and never sent a close`, !w.notReady && !!w.isRoot && w.sync.openPulls.size === 0 && closedSent(S.W).length === 0);
  if (mode === 'repaired') {
    const e = entry(w, x7);
    check(`${tag} the staged copy was INSTALLED, not discarded: one entry, L's refreshed 7 with its request`, e.length === 1 && e[0].json === lCopy.json && e[0].req?.opId === req.opId && !w.stagedRepair, JSON.stringify({ n: e.length, req: e[0]?.req?.opId?.slice(0, 6), repair: !!w.stagedRepair }));
    check(`${tag} the hold is UNCHANGED: its bound is the stamp L gave it`, e[0]?.holdTs === lCopy.publishTs && e[0].publishTs > lCopy.publishTs, JSON.stringify({ holdTs: e[0]?.holdTs, lTs: lCopy.publishTs }));
    check(`${tag} shown once, and said in the log`, fan.n === 1 && evs(S.W).includes('merge-staged-repaired'), String(fan.n));
    const sent = []; const r0 = S.W.am._route.bind(S.W.am); S.W.am._route = (to, type, payload) => { sent.push({ type, payload }); return true; };
    S.W.am._replayTo(w, idHex(await freshId()), 0, false); S.W.am._route = r0;
    const rp = sent.filter((f) => f.type === 'pubsub:deliver').flatMap((f) => f.payload.msgs || []).find((m) => m.msgId === x7);
    check(`${tag} a FRESH replay from W carries the refreshed 7 with its opId`, !!rp && rp.req?.opId === req.opId && rp.json === lCopy.json, JSON.stringify(rp && { req: !!rp.req }));
  } else {
    check(`${tag} still refused: W serves the old 7 and KEEPS the repair record`, entry(w, x7)[0]?.json === plain.json && w.stagedRepair?.staged?.size === 1 && fan.n === 0, JSON.stringify({ repair: w.stagedRepair?.staged?.size }));
    for (let i = 0; i < 8; i++) { S.fab.clock += 5000; S.W.am._mergeSweep(S.fab.clock); await S.fab.settle(); }
    const un = S.W.logs.filter((l) => l.ev === 'pubsub:merge-staged-unresolved');
    check(`${tag} the retry is BOUNDED and the outcome is SAID: one warn naming how many were left`, un.length === 1 && un[0].lvl === 'warn' && un[0].ctx?.n === 1 && !w.stagedRepair, JSON.stringify({ n: un.length, ctx: un[0]?.ctx, repair: !!w.stagedRepair }));
    check(`${tag} W still holds its own copy, untouched`, entry(w, x7).length === 1 && entry(w, x7)[0].json === plain.json && fan.n === 0);
    check(`${tag} r14: and it is COUNTED at this node, once`, S.W.am._mergeStats?.stagedUnresolved === 1, JSON.stringify(S.W.am._mergeStats));
  }
}

console.log(`\nfence_merge_complete_commit: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
