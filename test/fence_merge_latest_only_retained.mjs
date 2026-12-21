#!/usr/bin/env node
// =====================================================================
// fence_merge_latest_only_retained.mjs — 4.174.0: a merge on a METRIC
// (latest-only) topic completes when L offers a snapshot older than the
// newest W holds.
//
// The defect (prod 2026-12-20, axona-docs STATE 18:16Z): on a latest-only
// topic _cachePush drops a body not newer than the newest held and reports
// it held, but it never enters cacheIds. The ack's retention count read
// cacheIds only, so W acked retained 0 of 1, L logged merge-ack-short,
// aborted, and stayed root. Six metric topics stood with a second root on
// a droplet and re-offered about 80 times an hour each.
//
// Scenes (each states its precondition, so deleting the fix turns A red):
//   [A] metric topic, L holds an OLDER snapshot than W's newest → the ack is
//       full (retained 1 of 1), L demotes, W still holds only its newest.
//   [B] metric topic, L holds a NEWER snapshot → cached at W, ack full, L
//       demotes, W holds the newer one (the cover rule is not needed here).
//   [C] metric topic, L's snapshot is older, but W loses every body before
//       the ack → nothing covers it: the ack stays short, L stays root.
//   [D] ordinary topic, W loses a manifest body before the ack → short, as
//       fence_merge_retention_ack A (the cover rule touches metric topics only).
//   r2 (Aster 64a66daf, Orion 2febed42, Aster eefe84db):
//   [A] W also sends L's superseded snapshot to no child and to no app.
//   [E] the ONLY value newer than L's arrives after header admission; the ack
//       leans on it; it is pinned to the round and survives an expiry before
//       completion.
//   [F] a relay's DELIVER of a superseded snapshot: no fan-out, no app
//       delivery, the edge receipt kept, seq unchanged.
//   [G] a replicate push: a VERIFIED superseded snapshot is retained while the
//       newer is held; an older item that fails verification is not.
//   [H] (Aster 6c0f7582) two roots stamp independent counters; the OLDER
//       snapshot carries the higher seq. It goes nowhere, W's seq rises to it,
//       and W's next publish stamps above it. [F] also checks a relay's seq
//       follows a superseded body with a higher seq.
//
// Mutants (each red): drop covered(id) → A, E; do not pin the cover → E; let
// _ingestStamped fan out a superseded body → A, E, G; let _onDeliver fan it out
// → F; drop the verified-superseded set in _replicaRetained → G; move the seq
// high-water below the early return in _ingestStamped → H; drop it in the
// relay's superseded branch → F.
// Run: node test/fence_merge_latest_only_retained.mjs
// =====================================================================
import { splitScene } from './lib/mergeFixture.mjs';
import { METRIC_NAMESPACE } from '../src/pubsub/metrics.js';
import { T, TTL_MS } from '../src/pubsub/constants.js';
import { AxonaManager } from '../src/pubsub/AxonaManager.js';
import { makeRole } from '../src/pubsub/rootClaim.js';
import { buildEnvelope } from '../src/pubsub/envelope.js';
import { deriveTopicIdBig } from '../src/pubsub/post.js';
import { createAuthorIdentity } from '../src/identity/index.js';
import { idHex } from '../src/pubsub/ids.js';
import { sealTestDht } from './lib/testCapability.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };

console.log('fence_merge_latest_only_retained: a superseded metric snapshot counts as retained when a newer one is held');

const METRIC = (tag) => `${METRIC_NAMESPACE}${'0'.repeat(60)}${tag}`;   // isMetricTopicName is a prefix test

/**
 * order: 'l-older' stamps L first (older), 'l-newer' stamps W first, 'w-first'
 * stamps W then L (L newer than W's baseline). lose(S) runs just before the ack.
 * beforeIngest(S) runs once, just before W ingests L's first data frame.
 * W's fan-out and app delivery are recorded by msgId from the trigger on.
 */
async function scene(name, order, lose = () => {}, beforeIngest = null, lSeqBase = 0) {
  const S = await splitScene(name);
  if (lSeqBase) S.lRole.seq = lSeqBase;   // L's root has stamped more than W's: its counter runs ahead
  let lBody, wBody;
  if (order === 'l-older') { lBody = await S.stamp(S.Ln, 1); wBody = await S.stamp(S.W, 2); }
  else { wBody = await S.stamp(S.W, 1); lBody = await S.stamp(S.Ln, 2); }
  const orig = S.W.am._mergeManifestHash.bind(S.W.am);
  S.W.am._mergeManifestHash = async (bodies, dels) => { lose(S); return orig(bodies, dels); };
  const fanned = [], delivered = [];
  const of = S.W.am._fanout.bind(S.W.am), od = S.W.am._deliverToApp.bind(S.W.am);
  S.W.am._fanout = (role, m, ex) => { fanned.push(m?.msgId); return of(role, m, ex); };
  S.W.am._deliverToApp = (t, j, id, ...rest) => { delivered.push(id); return od(t, j, id, ...rest); };
  if (beforeIngest) {
    const oi = S.W.am._ingestStampedBatch.bind(S.W.am); let done = false;
    S.W.am._ingestStampedBatch = async (role, msgs, cut) => { if (!done && role === S.wRole && (msgs || []).length) { done = true; await beforeIngest(S); } return oi(role, msgs, cut); };
  }
  await S.trigger();
  return {
    S, lBody, wBody, fanned, delivered,
    acked: S.logs(S.W, 'merge-acked')[0]?.ctx,
    short: S.logs(S.Ln, 'merge-ack-short')[0]?.ctx,
  };
}

{ // A — the defect
  const { S, lBody, wBody, acked, short, fanned, delivered } = await scene(METRIC('a1'), 'l-older');
  const pre = S.wRole.latestOnly === true && S.lRole.latestOnly === true;
  check('A precondition: both roles are latest-only (metric topic)', pre, JSON.stringify({ w: S.wRole.latestOnly, l: S.lRole.latestOnly }));
  check('A L offers an older snapshot: ack full (retained 1 of 1), no ack-short, L demotes',
    !!acked && acked.full === true && acked.retained === 1 && acked.bodies === 1 && !short && S.lRole.isRoot === false,
    JSON.stringify({ acked, short, lRoot: S.lRole.isRoot }));
  check('A W still holds only its newest snapshot (the older one is not cached)',
    S.wRole.cacheIds.has(wBody) && !S.wRole.cacheIds.has(lBody), JSON.stringify(S.wRole.cache.map((c) => c.msgId.slice(0, 8))));
  check('A W sends L\'s superseded snapshot to no child and no app (Orion 2febed42 A)',
    !fanned.includes(lBody) && !delivered.includes(lBody), JSON.stringify({ fanned: fanned.map((x) => String(x).slice(0, 8)), delivered: delivered.map((x) => String(x).slice(0, 8)) }));
}
{ // B — L newer: ordinary path, no cover needed
  const { S, lBody, acked, short } = await scene(METRIC('b1'), 'l-newer');
  check('B L offers a newer snapshot: cached at W, ack full, L demotes',
    !!acked && acked.full === true && acked.retained === 1 && !short && S.lRole.isRoot === false && S.wRole.cacheIds.has(lBody),
    JSON.stringify({ acked, short, lRoot: S.lRole.isRoot }));
}
{ // C — cover must be held at ack time
  const { S, acked, short } = await scene(METRIC('c1'), 'l-older', (S) => {
    S.wRole.cache.length = 0; S.wRole.cacheIds.clear(); S.wRole.cacheBytes = 0;
  });
  check('C W lost its newest before the ack: nothing covers L\'s snapshot, short, L stays root',
    !!acked && acked.full === false && acked.retained === 0 && !!short && S.lRole.isRoot === true,
    JSON.stringify({ acked, short, lRoot: S.lRole.isRoot }));
}
{ // D — ordinary topic unchanged
  const { S, lBody, acked, short } = await scene('fence-latest-only-ordinary', 'l-older', (S) => {
    const id = S.lRole.cache[0]?.msgId;
    const i = S.wRole.cache.findIndex((c) => c.msgId === id);
    if (i >= 0) { S.wRole.cacheBytes -= S.wRole.cache[i].bytes; S.wRole.cache.splice(i, 1); S.wRole.cacheIds.delete(id); }
  });
  check('D ordinary topic: precondition not latest-only', S.wRole.latestOnly !== true, String(S.wRole.latestOnly));
  check('D ordinary topic, a manifest body lost: short, L stays root (unchanged)',
    !!acked && acked.full === false && acked.retained === 0 && !!short && S.lRole.isRoot === true && !S.wRole.cacheIds.has(lBody),
    JSON.stringify({ acked, short, lRoot: S.lRole.isRoot }));
}

{ // E — the cover arrives AFTER header admission and is pinned to the round (Aster 64a66daf)
  const COVER = 'c0' + 'e'.repeat(62);
  let coverTs = 0, atAck = null;
  const { S, acked, short } = await scene(METRIC('e1'), 'w-first', () => {}, async (S) => {
    // W's baseline (its first stamp) is older than L's snapshot; a NEWER value
    // reaches W only now, after the header was admitted: the sole cover.
    coverTs = S.fab.clock + 5;
    S.W.am._cachePush(S.wRole, { msgId: COVER, publishTs: coverTs, json: '{"cover":1}', seq: 99 });
    const or = S.W.am._route.bind(S.W.am);
    S.W.am._route = (target, type, payload, ...rest) => {
      if (type === T.REPLAYACK && !atAck) {
        const pinned = !!S.wRole.merge?.pins?.has(COVER);
        S.W.am._expireCache(S.wRole, coverTs + TTL_MS + 1);   // cache pressure before completion: every unpinned entry ages out
        atAck = { pinned, survived: S.wRole.cacheIds.has(COVER), disposition: payload?.disposition };
      }
      return or(target, type, payload, ...rest);
    };
  });
  check('E precondition: the only value newer than L\'s snapshot arrived after admission, and the ack leaned on it',
    !!atAck && atAck.disposition === 'full' && !!acked && acked.full === true, JSON.stringify({ atAck, acked, short }));
  check('E the covering value is pinned to the round at the ack and survives an expiry before completion',
    !!atAck && atAck.pinned === true && atAck.survived === true, JSON.stringify(atAck));
}

{ // H — the older snapshot carries the HIGHER seq (Aster 6c0f7582)
  let lSeq = null;
  const { S, lBody, wBody, acked, fanned, delivered } = await scene(METRIC('h1'), 'l-older', () => {}, (S) => { lSeq = S.lRole.cache.at(-1)?.seq ?? null; }, 40);
  const wSeqAtW = S.wRole.cache.find((c) => c.msgId === wBody)?.seq;
  check('H precondition: two roots stamped independent counters, the OLDER snapshot carries the higher seq',
    Number.isFinite(lSeq) && Number.isFinite(wSeqAtW) && lSeq > wSeqAtW && !!acked && acked.full === true, JSON.stringify({ lSeq, wSeqAtW, acked }));
  check('H the superseded snapshot goes to no child and no app, and W\'s seq high-water rises to it',
    !fanned.includes(lBody) && !delivered.includes(lBody) && S.wRole.seq >= lSeq, JSON.stringify({ wSeq: S.wRole.seq, lSeq }));
  const next = await S.stamp(S.W, 3);
  const nSeq = S.wRole.cache.find((c) => c.msgId === next)?.seq;
  check('H W\'s next publish stamps above every seq it admitted (no reused or backward cursor)',
    Number.isFinite(nSeq) && nSeq > lSeq && nSeq > wSeqAtW, JSON.stringify({ nSeq, lSeq, wSeqAtW }));
}

const author = await createAuthorIdentity();
const nowRef = { t: 1_700_000_000_000 };
const mkDht = (self) => ({ verdictsSupported: true, getSelfId: () => self, onRoutedMessage: () => {}, routeMessage: async () => ({ consumed: true }), neighbors: () => [], bridgeId: () => null });
const mDesc = { region: 'useast', owner: null, name: METRIC('fg'), write: 'open' };
const MT = await deriveTopicIdBig(mDesc);
const body = async (k, ts) => { const env = await buildEnvelope({ topic: mDesc, message: { k }, seq: k, identity: author, ts }); return { json: JSON.stringify(env), publishTs: ts, msgId: env.msgId, seq: k }; };

{ // F — relay DELIVER of a superseded snapshot (Orion 2febed42 B)
  const R_ID = MT ^ (1n << 12n);
  const R = new AxonaManager({ dht: sealTestDht(mkDht(R_ID)), now: () => nowRef.t });
  R.nodeId = R_ID; R.setLogSink(() => {});
  const role = makeRole(MT, false, nowRef.t); role.latestOnly = true; R.axonRoles.set(MT, role);
  const newer = await body(2, nowRef.t - 1_000), older = await body(1, nowRef.t - 5_000);
  R._cachePush(role, newer); role.seq = 2;
  const fanned = [], delivered = [], edges = [];
  const of = R._fanout.bind(R), od = R._deliverToApp.bind(R), oe = R._edgeRecv.bind(R);
  R._fanout = (r, m, ex) => { fanned.push(m?.msgId); return of(r, m, ex); };
  R._deliverToApp = (t, j, id, ...rest) => { delivered.push(id); return od(t, j, id, ...rest); };
  R._edgeRecv = (id, from) => { edges.push(id); return oe(id, from); };
  await R._onDeliver({ topicId: idHex(MT), msgs: [older] }, { targetId: R.nodeId });
  check('F a relay sends an older DELIVER to no child and no app, keeps the edge receipt, and leaves seq',
    !fanned.includes(older.msgId) && !delivered.includes(older.msgId) && edges.includes(older.msgId) && role.seq === 2 && role.cacheIds.has(newer.msgId) && !role.cacheIds.has(older.msgId),
    JSON.stringify({ fanned: fanned.length, delivered: delivered.length, edges: edges.length, seq: role.seq }));
  const olderHi = await body(9, nowRef.t - 4_000);   // older than the held snapshot, from a root whose counter ran ahead
  await R._onDeliver({ topicId: idHex(MT), msgs: [olderHi] }, { targetId: R.nodeId });
  check('F a relay\'s seq high-water follows a superseded body that carries a higher seq; still no fan-out, no app delivery',
    role.seq === 9 && !fanned.includes(olderHi.msgId) && !delivered.includes(olderHi.msgId) && edges.includes(olderHi.msgId), JSON.stringify({ seq: role.seq }));
}

{ // G — a replicate push carrying a superseded snapshot (Orion 2febed42 C, Aster eefe84db)
  const B_ID = MT ^ (1n << 13n), W_HEX = idHex(MT ^ (1n << 14n));
  // topicLifetime off: a hand-built push carries no generation, and the grant rule would
  // refuse it before ingest. _replicaRetained, the code under test, reads neither.
  const B = new AxonaManager({ dht: sealTestDht(mkDht(B_ID)), now: () => nowRef.t, rootReplicas: 1, replicateDelta: true, topicLifetime: false });
  B.nodeId = B_ID; B.setLogSink(() => {});
  const meta = { targetId: B_ID, isTerminal: true, hopCount: 1, fromId: W_HEX };
  const newer = await body(4, nowRef.t - 1_000), older = await body(3, nowRef.t - 5_000);
  const push = (msgs, hw) => B._onReplicate({ topicId: idHex(MT), from: W_HEX, msgs, dels: [], rd: { hw, since: null } }, meta);
  const r1 = await push([newer], newer.publishTs);
  const role = B.axonRoles.get(MT);
  check('G precondition: the backup took the newer snapshot and is latest-only',
    r1?.retained === true && role?.latestOnly === true && role.cacheIds.has(newer.msgId), JSON.stringify({ r1, lo: role?.latestOnly }));
  const r2 = await push([older], newer.publishTs);
  check('G a push carrying a verified superseded snapshot is retained while the newer one is held',
    r2?.retained === true && !role.cacheIds.has(older.msgId), JSON.stringify({ r2 }));
  const forged = { ...older, json: older.json.replace('"k":3', '"k":33') };
  const r3 = await push([forged], newer.publishTs);
  check('G a push carrying an older item that fails verification is NOT retained (no timestamp-only cover)',
    r3?.retained === false, JSON.stringify({ r3 }));
}

console.log(`\nfence_merge_latest_only_retained: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
