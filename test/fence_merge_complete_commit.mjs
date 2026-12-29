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
import { ROOT_VERIFY_FIRST_MS, T as PT } from '../src/pubsub/constants.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const entry = (role, id) => role.cache.filter((c) => c.msgId === id);
const evs = (n) => n.logs.map((l) => l.ev.replace('pubsub:', ''));
const closedSent = (n) => n.routed.filter((r) => r.type === PT.MERGE_CLOSED);

console.log('fence_merge_complete_commit: the close follows the promotion and the commit');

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

console.log(`\nfence_merge_complete_commit: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
