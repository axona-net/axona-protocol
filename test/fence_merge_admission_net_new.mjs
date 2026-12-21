#!/usr/bin/env node
// =====================================================================
// fence_merge_admission_net_new.mjs — 4.175.0: merge admission counts only
// the bodies W does not already hold (Region Map v0.12 open question 14;
// Aster 7a66b2fa, Orion d04f6051; David 2026-12-21 "Let's do all of these").
//
// THE DEFECT (4.174.0, mergeMachine.js header admission): needN = baselineN
// + h.bodies + MERGE_WRITE_RESERVE_ENTRIES. A body both sides hold is counted
// once in W's baseline and again in the export. With CACHE_MAX 1024 and the
// 64 reserve, two roots sharing more than about 480 cached messages were
// refused-capacity on every retry and kept two roots.
//
// THE FIX (r2 and r3, Aster 8b4a564e and 233d2c56, Orion 9a54f7b2 and
// 8c5c486f): the loser's header carries `idx`, one admitKey per body of the
// sealed export (128 bits of the id in base64url), inside the routed packing
// budget or left out. W counts exactly the ids it holds as
// shared and admits on baselineN + (bodies - shared) + reserve. The index is
// BOUND to the round: a data frame naming an id outside it aborts the round,
// W removes what the round added (its pre-round baseline is what it holds),
// and L is answered refused-capacity and stays root with custody. No index, a
// short one, a malformed or duplicated id keeps the 4.174.0 count. Bytes keep
// the 4.174.0 whole-export count (wire bytes are not subtracted from stored
// bytes). The reserve and both caps are unchanged.
//
// W's cap here: replayCacheSize = 64 + 6, so W admits only when baseline +
// net-new bodies <= 6.
//   [A] shared history that fits: W holds 5; L holds the same 5 and 1 more.
//       Old count 5 + 6 = 11 > 6, refused; net-new 5 + 1 = 6, admitted. L
//       demotes, W holds all 6, and W's cache is within its cap.
//   [B] oversized stays refused: W 5 shared, L 5 shared + 3 more: 5 + 3 = 8 > 6.
//   [C] an old loser (no index): the shared case of A is refused, as 4.174.0.
//   [D] a short index (the net-new id dropped): ignored, refused as 4.174.0.
//   [E] a malformed id (upper case): ignored, refused as 4.174.0.
//   [F] a duplicated id: ignored, refused as 4.174.0.
//   [G] the index names an id the loser never sends, and the loser sends one
//       the index did not name: admitted on the index, then ABORTED at the
//       frame; L stays root; W holds exactly its pre-round 5.
//   [G2] the same, with the break in a LATER frame after an earlier one added a
//        body: that body is removed, and W again holds exactly its pre-round 4.
//   [I] (Orion 9a54f7b2) a frame whose ids outgrow the header's body count is
//       aborted before pinning, on an unindexed round too.
//   [J] (r3) a frame carrying a body its slice did not declare is aborted
//       before any mutation.
//   [K] (r3) the ingest caps bind even after admission: over the admitted
//       net-new budget, and over the cache cap.
//   [M] (r3) the motivating case at scale: 481 shared + 1 on the default cap.
//   [N] (r3) a full index of CACHE_MAX keys fits the routed packing budget.
//   [H] the byte cap still binds.
//
//   [P] (r4, Aster 225abe6d) an ordinary write crossing the await of a
//       near-cap transfer is kept when the merge is then refused; [P2] a body
//       W accepted as an ordinary write is W's even if the frame declared it.
//   [Q] (r4) a loser that understates its bytes cannot eat the write reserve.
//   [K3][K4] (r4) the frame check counts the unused reserve and pending room.
//   [D1] (r4) a retraction whose signed kill verifies at W stands on abort;
//       [D2] a marker with no proof leaves nothing on abort; [D3] and is
//       applied when the round completes.
//   [R] (r4, Orion a3123073) the abort's removal clears the replica chain and
//       tells the tombstone-authority mirror; [R2][R3] a malformed slice aborts.
//
//   [X][X2][X3] (r5, Aster cfff56e4) a HANDOFF or a replay-up arriving during
//       a near-cap merge is refused at the cache commit when it does not fit
//       beside what the reservation speaks for; the ordinary write is kept and
//       the merge completes. With room to spare the HANDOFF is taken.
//   [Y] (r5) a terminal manifest that fails leaves a staged bare marker
//       unapplied. [Z] one id as a body and a deletion is refused.
//   [Z2][Z3] (r5, Orion 0b6f60b5) a deletion id twice is refused; a terminal
//       manifest that is not the header's is acked short.
// r5 mutants (each red): imports ignore the reservation → X, X2; the room owed
// to the round, or the unused reserve, is not counted → X; staged markers
// applied whatever the verdict → Y; body-and-deletion accepted → Z; a deletion
// id twice → Z2; header hash not bound → Z3.
//
// r4 mutants (each red): frame check without the reserve → Q, K3; without
// pending → K4; added recorded before verification → P2; every marker applied
// at once → D2; staged markers never applied → D3; no cleanup after an abort
// inside the await → D1; pending never released → P; removal skips the
// shadows → R; no slice shape check → R2, R3.
// Mutants (each red): ignore the index (old count) → A; no length check → D;
// no format check → E; no duplicate check → F; no frame check against the
// index → G, G2; abort without removing what the round added → G2; no overrun check → I.
// Run: node test/fence_merge_admission_net_new.mjs
// =====================================================================
import { MERGE_WRITE_RESERVE_ENTRIES, MERGE_WRITE_RESERVE_BYTES, CACHE_MAX, admitKey } from '../src/pubsub/constants.js';
import { buildEnvelope } from '../src/pubsub/envelope.js';
import { utf8Bytes, WIRE_PACK_BODY } from '../src/transport/wire.js';
import { randomBytes } from 'node:crypto';
import { splitScene, author, idHex } from './lib/mergeFixture.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const CAP = MERGE_WRITE_RESERVE_ENTRIES + 6;

console.log('fence_merge_admission_net_new: merge admission counts only what W does not hold');

/**
 * W stamps `shared` bodies; L is given the same entries, then stamps `own`
 * more of its own. `tapHeader(h)` may rewrite the header frame before W reads it.
 */
async function scene(name, shared, own, { tapHeader = null, wOpts = {} } = {}) {
  const S = await splitScene(name, { wOpts: { replayCacheSize: CAP, ...wOpts } });
  const ids = [];
  for (let k = 0; k < shared; k++) ids.push(await S.stamp(S.W, 100 + k));
  for (const c of S.wRole.cache) S.Ln.am._cachePush(S.lRole, { msgId: c.msgId, publishTs: c.publishTs, json: c.json, seq: c.seq });
  for (let k = 0; k < own; k++) ids.push(await S.stamp(S.Ln, 200 + k));
  if (tapHeader) {
    const orig = S.W.am._mergeIngestFrame.bind(S.W.am);
    S.W.am._mergeIngestFrame = (payload, meta) => { if (payload?.header) payload = { ...payload, header: tapHeader({ ...payload.header }) }; return orig(payload, meta); };
  }
  await S.trigger();
  return {
    S, ids,
    refused: S.logs(S.W, 'refused-capacity')[0]?.ctx,
    admitted: S.logs(S.W, 'merge-admitted')[0]?.ctx,
  };
}

{ // A
  const { S, ids, refused, admitted } = await scene('netnew-A', 5, 1);
  check('A precondition: L holds W\'s 5 and one more, so the export is 6 bodies with 5 shared',
    S.lRole.cache.length === 6 && !!admitted && admitted.bodies === 6 && admitted.shared === 5, JSON.stringify({ l: S.lRole.cache.length, admitted }));
  check('A shared history that fits is ADMITTED (5 held + 1 net-new <= 6; the old count was 11)',
    !!admitted && !refused && admitted.netBodies === 1, JSON.stringify({ admitted, refused }));
  check('A L demotes, W holds all six, and W\'s cache is within its cap',
    S.lRole.isRoot === false && ids.every((id) => S.wRole.cacheIds.has(id)) && S.wRole.cache.length <= CAP,
    JSON.stringify({ lRoot: S.lRole.isRoot, w: S.wRole.cache.length }));
}
{ // B
  const { S, refused, admitted } = await scene('netnew-B', 5, 3);
  check('B an export with 3 net-new bodies at a W holding 5 is still REFUSED (5 + 3 > 6), and L stays root',
    !!refused && !admitted && refused.shared === 5 && refused.netBodies === 3 && S.lRole.isRoot === true,
    JSON.stringify({ refused, admitted }));
}
{ // C
  const { refused, admitted } = await scene('netnew-C', 5, 1, { tapHeader: (h) => { delete h.idx; return h; } });
  check('C an old loser\'s header (no index) keeps the whole-export count: the shared case is refused',
    !!refused && !admitted && refused.shared === 0 && refused.netBodies === 6, JSON.stringify({ refused }));
}
{ // D
  const { refused, admitted } = await scene('netnew-D', 5, 1, { tapHeader: (h) => { h.idx = h.idx.slice(0, -1); return h; } });
  check('D a short index (the net-new id dropped, so it would read as all shared) is ignored: refused on the whole-export count',
    !!refused && !admitted && refused.shared === 0, JSON.stringify({ refused }));
}
{ // E
  const { refused, admitted } = await scene('netnew-E', 5, 1, { tapHeader: (h) => { h.idx = [...h.idx]; h.idx[h.idx.length - 1] = 'not a key!'; return h; } });
  check('E a malformed key (the net-new one replaced by a string that is not 22 base64url characters) is ignored: refused on the whole-export count',
    !!refused && !admitted && refused.shared === 0, JSON.stringify({ refused }));
}
{ // F duplicated id
  const { refused, admitted } = await scene('netnew-F', 5, 1, { tapHeader: (h) => { h.idx = [...h.idx]; h.idx[h.idx.length - 1] = h.idx[0]; return h; } });
  check('F a duplicated id (the net-new one replaced by a shared one) is ignored: refused on the whole-export count',
    !!refused && !admitted && refused.shared === 0, JSON.stringify({ refused }));
}
{ // G the frame names an id the index did not
  const FAKE = admitKey('a'.repeat(64));
  const { S, ids, refused, admitted } = await scene('netnew-G', 5, 1, { tapHeader: (h) => { h.idx = [...h.idx]; h.idx[h.idx.length - 1] = FAKE; return h; } });
  const violated = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
  const own = ids[ids.length - 1];
  check('G precondition: admitted on the index (5 shared + 1 named net-new)', !!admitted && admitted.shared === 5 && admitted.netBodies === 1, JSON.stringify({ admitted, refused }));
  check('G the frame carrying an id outside the index ABORTS the round, and L stays root',
    !!violated && violated.why === 'id-outside-index' && S.lRole.isRoot === true, JSON.stringify({ violated, lRoot: S.lRole.isRoot }));
  check('G W holds exactly its pre-round five: the unnamed body was not kept, nothing of the baseline was lost',
    S.wRole.cache.length === 5 && !S.wRole.cacheIds.has(own) && ids.slice(0, 5).every((id) => S.wRole.cacheIds.has(id)) && S.wRole.sync.openPulls.size === 0,
    JSON.stringify({ w: S.wRole.cache.length, hasOwn: S.wRole.cacheIds.has(own), pulls: S.wRole.sync.openPulls.size }));
}
{ // G2 a LATER frame breaks the index, after an earlier one added a body
  const S = await splitScene('netnew-G2', { wOpts: { replayCacheSize: CAP } });
  const shared = []; for (let k = 0; k < 4; k++) shared.push(await S.stamp(S.W, 100 + k));   // 4 held + 2 net-new fits the cap of 6
  for (const c of S.wRole.cache) S.Ln.am._cachePush(S.lRole, { msgId: c.msgId, publishTs: c.publishTs, json: c.json, seq: c.seq });
  const big1 = await S.stamp(S.Ln, 201, 24 * 1024), big2 = await S.stamp(S.Ln, 202, 24 * 1024);
  let frames = 0, firstAdded = null;
  const orig = S.W.am._mergeIngestFrame.bind(S.W.am);
  S.W.am._mergeIngestFrame = (payload, meta) => {
    if (payload?.slice && !payload.header) {
      frames++;
      if (frames === 2) { firstAdded = [big1, big2].filter((id) => S.wRole.cacheIds.has(id)); payload = { ...payload, slice: { ...payload.slice, bodies: [...payload.slice.bodies, 'b'.repeat(64)] } }; }
    }
    return orig(payload, meta);
  };
  await S.trigger();
  const violated = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
  check('G2 precondition: the export spans at least two frames, and the first one added a net-new body to W',
    frames >= 2 && Array.isArray(firstAdded) && firstAdded.length >= 1, JSON.stringify({ frames, firstAdded }));
  check('G2 the second frame breaks the index: the round aborts, the body the first frame added is removed, W holds its pre-round four, L stays root',
    !!violated && violated.added >= 1 && S.wRole.cache.length === 4 && shared.every((id) => S.wRole.cacheIds.has(id)) && !S.wRole.cacheIds.has(big1) && !S.wRole.cacheIds.has(big2) && S.lRole.isRoot === true,
    JSON.stringify({ violated, w: S.wRole.cache.length, lRoot: S.lRole.isRoot }));
}
{ // I a frame that outgrows the header, on an UNINDEXED round
  const S = await splitScene('netnew-I', { wOpts: { replayCacheSize: CAP } });
  for (let k = 0; k < 2; k++) await S.stamp(S.W, 100 + k);
  for (let k = 0; k < 2; k++) await S.stamp(S.Ln, 200 + k);
  const base = S.wRole.cache.map((c) => c.msgId);
  const orig = S.W.am._mergeIngestFrame.bind(S.W.am);
  let tapped = false;
  S.W.am._mergeIngestFrame = (payload, meta) => {
    if (payload?.header) { const h = { ...payload.header }; delete h.idx; payload = { ...payload, header: h }; }
    else if (payload?.slice && !tapped) { tapped = true; payload = { ...payload, slice: { ...payload.slice, bodies: [...payload.slice.bodies, 'c'.repeat(64)] } }; }
    return orig(payload, meta);
  };
  await S.trigger();
  const violated = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
  check('I a frame whose ids outgrow the header\'s body count is aborted before pinning, even with no index; W keeps its baseline, L stays root',
    !!violated && violated.why === 'manifest-overrun' && S.lRole.isRoot === true && S.wRole.cache.length === base.length && base.every((id) => S.wRole.cacheIds.has(id)),
    JSON.stringify({ violated, w: S.wRole.cache.length, lRoot: S.lRole.isRoot }));
}
{ // J a frame carries a body its slice did not declare
  const S = await splitScene('netnew-J', { wOpts: { replayCacheSize: CAP } });
  for (let k = 0; k < 2; k++) await S.stamp(S.W, 100 + k);
  for (let k = 0; k < 2; k++) await S.stamp(S.Ln, 200 + k);
  const base = S.wRole.cache.map((c) => c.msgId);
  const orig = S.W.am._mergeIngestFrame.bind(S.W.am); let tapped = false;
  S.W.am._mergeIngestFrame = (payload, meta) => {
    if (payload?.slice && !payload.header && !tapped && (payload.msgs || []).length) { tapped = true; const extra = { ...payload.msgs[0], msgId: 'd'.repeat(64) }; payload = { ...payload, msgs: [...payload.msgs, extra] }; }
    return orig(payload, meta);
  };
  await S.trigger();
  const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
  check('J a frame carrying a body its slice did not declare is aborted before any mutation; W keeps its baseline, L stays root',
    v?.why === 'frame-body-undeclared' && S.lRole.isRoot === true && S.wRole.cache.length === base.length && !S.wRole.cacheIds.has('d'.repeat(64)), JSON.stringify({ v, w: S.wRole.cache.length }));
}
{ // K the ingest caps bind even when the counts were admitted (white box: the admitted budget and the cap are cut after admission)
  for (const [name, cut, why] of [['netnew-K1', (S, p) => { p.netBodies = 0; }, 'over-admitted'], ['netnew-K2', (S) => { S.W.am._cacheMax = S.wRole.cache.length; }, 'ingest-over-cap']]) {
    const S = await splitScene(name, { wOpts: { replayCacheSize: CAP } });
    for (let k = 0; k < 3; k++) await S.stamp(S.W, 100 + k);
    for (const c of S.wRole.cache) S.Ln.am._cachePush(S.lRole, { msgId: c.msgId, publishTs: c.publishTs, json: c.json, seq: c.seq });
    await S.stamp(S.Ln, 200);
    const orig = S.W.am._mergeIngestFrame.bind(S.W.am); let done = false;
    S.W.am._mergeIngestFrame = (payload, meta) => {
      if (payload?.slice && !payload.header && !done) { done = true; const p = [...S.wRole.sync.openPulls.values()][0]; if (p) cut(S, p); }
      return orig(payload, meta);
    };
    await S.trigger();
    const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
    check(`K ${why}: the round aborts before the body is added; W holds its three, L stays root`,
      v?.why === why && S.lRole.isRoot === true && S.wRole.cache.length === 3, JSON.stringify({ v, w: S.wRole.cache.length }));
  }
}
// ── r4 (Aster 225abe6d) ──────────────────────────────────────────────────
/** 4 shared at W and L, then two 24 KiB bodies of L's own: the export spans two frames. `before(S, shared)` runs after the shared copy and before L's own bodies. */
async function twoFrameScene(name, { wOpts = {}, before = null } = {}) {
  const S = await splitScene(name, { wOpts: { replayCacheSize: CAP, ...wOpts } });
  const shared = []; for (let k = 0; k < 4; k++) shared.push(await S.stamp(S.W, 100 + k));
  for (const c of S.wRole.cache) S.Ln.am._cachePush(S.lRole, { msgId: c.msgId, publishTs: c.publishTs, json: c.json, seq: c.seq });
  if (before) await before(S, shared);
  const big1 = await S.stamp(S.Ln, 201, 24 * 1024), big2 = await S.stamp(S.Ln, 202, 24 * 1024);
  return { S, shared, big1, big2 };
}
/** Tap W's frames: `onFrame(n, payload)` may return a rewritten payload for data frame n (1-based). */
function tapFrames(S, onFrame) {
  const orig = S.W.am._mergeIngestFrame.bind(S.W.am); let n = 0;
  S.W.am._mergeIngestFrame = (payload, meta) => { if (payload?.slice && !payload.header) { n++; payload = onFrame(n, payload) || payload; } return orig(payload, meta); };
}
const breakIndex = (payload) => ({ ...payload, slice: { ...payload.slice, bodies: [...payload.slice.bodies, 'b'.repeat(64)] } });
/** Run `fn` once, inside W's first body ingest of the round: an ordinary write crossing the frame's await. */
function crossAwait(S, fn) {
  const orig = S.W.am._ingestStampedBatch.bind(S.W.am); let done = false;
  S.W.am._ingestStampedBatch = async (role, msgs, cut, ins) => { if (!done && role === S.wRole && S.wRole.sync.openPulls.size) { done = true; await fn(); } return orig(role, msgs, cut, ins); };
}
const pubAtW = (S, json) => S.W.handlers.get('pubsub:pub')({ topicId: idHex(S.Lt.topicId), json }, S.meta(S.W));

{ // P an ordinary write crosses the await of a near-cap transfer, and the merge is then refused
  const { S, shared, big1, big2 } = await twoFrameScene('netnew-P');                 // 4 + 2 + 64 = 70 = CAP: admitted with no room to spare
  S.fab.clock += 10;
  const env = await buildEnvelope({ topic: S.Lt.desc, message: { k: 900 }, seq: 900, identity: author, ts: S.fab.clock });
  let wrote = null;
  crossAwait(S, async () => { wrote = await pubAtW(S, JSON.stringify(env)); });
  tapFrames(S, (n, payload) => (n === 2 ? breakIndex(payload) : null));
  await S.trigger();
  const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx, admitted = S.logs(S.W, 'merge-admitted')[0]?.ctx;
  check('P precondition: admitted exactly at the cap (4 held + 2 net-new + the 64 reserve = 70), and the ordinary write landed inside frame 1\'s await',
    !!admitted && admitted.baselineN + admitted.netBodies + MERGE_WRITE_RESERVE_ENTRIES === CAP && wrote !== null && S.logs(S.W, 'refused-merge-reserve').length === 0, JSON.stringify({ admitted, wrote }));
  check('P the round is then refused (frame 2 breaks the index): W keeps its four AND the write it accepted during the await; the frame\'s body is removed; L stays root',
    !!v && S.wRole.cacheIds.has(env.msgId) && shared.every((id) => S.wRole.cacheIds.has(id)) && !S.wRole.cacheIds.has(big1) && !S.wRole.cacheIds.has(big2) && S.wRole.cache.length === 5 && S.lRole.isRoot === true,
    JSON.stringify({ v, w: S.wRole.cache.length, hasWrite: S.wRole.cacheIds.has(env.msgId), lRoot: S.lRole.isRoot }));
  check('P nothing is left checked in: the pending room is back to zero', (S.wRole.merge?.pending?.entries ?? 0) === 0 && (S.wRole.merge?.pending?.bytes ?? 0) === 0, JSON.stringify(S.wRole.merge?.pending));
}
{ // P2 rollback ownership: the SAME body reaches W as an ordinary write while the frame carrying it awaits
  const { S, shared, big1 } = await twoFrameScene('netnew-P2');
  const json = S.lRole.cache.find((c) => c.msgId === big1).json;
  crossAwait(S, async () => { await pubAtW(S, json); });
  tapFrames(S, (n, payload) => (n === 2 ? breakIndex(payload) : null));
  await S.trigger();
  const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
  check('P2 a body W accepted as an ordinary write is W\'s, even though the frame declared it: the abort leaves it (r3 removed it as round-added)',
    !!v && S.wRole.cacheIds.has(big1) && S.wRole.cache.length === 5 && shared.every((id) => S.wRole.cacheIds.has(id)) && v.added === 0,
    JSON.stringify({ v, w: S.wRole.cache.length, hasBig1: S.wRole.cacheIds.has(big1) }));
}
{ // Q the loser understates its bytes: the frames may not eat the write reserve's room
  const { S, shared, big1, big2 } = await twoFrameScene('netnew-Q', { wOpts: { replayCacheBytes: MERGE_WRITE_RESERVE_BYTES + 32 * 1024 } });
  const orig = S.W.am._mergeIngestFrame.bind(S.W.am);
  S.W.am._mergeIngestFrame = (payload, meta) => { if (payload?.header) payload = { ...payload, header: { ...payload.header, bytes: 0 } }; return orig(payload, meta); };
  await S.trigger();
  const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx, admitted = S.logs(S.W, 'merge-admitted')[0]?.ctx;
  check('Q precondition: a header claiming 0 bytes is admitted, and the two bodies alone would fit the byte cap (r3 took both)',
    !!admitted && S.wRole.cacheBytes + 2 * 24 * 1024 < MERGE_WRITE_RESERVE_BYTES + 32 * 1024, JSON.stringify({ admitted, b: S.wRole.cacheBytes }));
  check('Q the frame that would leave less than the unused write reserve is refused: W keeps its four, L stays root',
    v?.why === 'ingest-over-cap' && S.wRole.cache.length === 4 && shared.every((id) => S.wRole.cacheIds.has(id)) && !S.wRole.cacheIds.has(big1) && !S.wRole.cacheIds.has(big2) && S.lRole.isRoot === true,
    JSON.stringify({ v, w: S.wRole.cache.length, lRoot: S.lRole.isRoot }));
}
{ // K3, K4 the entry check counts the unused reserve and the pending room (white box, cut after admission)
  for (const [name, cut, label] of [
    ['netnew-K3', (S) => { S.W.am._cacheMax = S.wRole.cache.length + 1; }, 'the body fits the cache alone but not beside the unused reserve'],
    ['netnew-K4', (S) => { S.wRole.merge.pending = { entries: 3, bytes: 0 }; }, 'three bodies another frame has checked in are counted'],
  ]) {
    const S = await splitScene(name, { wOpts: { replayCacheSize: CAP } });
    for (let k = 0; k < 3; k++) await S.stamp(S.W, 100 + k);
    for (const c of S.wRole.cache) S.Ln.am._cachePush(S.lRole, { msgId: c.msgId, publishTs: c.publishTs, json: c.json, seq: c.seq });
    await S.stamp(S.Ln, 200);
    let done = false;
    tapFrames(S, () => { if (!done) { done = true; cut(S); } return null; });
    await S.trigger();
    const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
    check(`${name.slice(7)} ingest-over-cap: ${label}; W holds its three, L stays root`, v?.why === 'ingest-over-cap' && S.lRole.isRoot === true && S.wRole.cache.length === 3, JSON.stringify({ v, w: S.wRole.cache.length }));
  }
}
/**
 * The export puts deletions in its LAST frame, so no later frame can abort the
 * round after one is applied. The abort here comes from inside that frame's own
 * await: once its deletions are done and its bodies are about to be ingested,
 * the same frame is delivered again, which W refuses and aborts on. `strip`
 * removes the signed proof first, leaving the loser's bare marker.
 */
function delFrameScene(S, X, { strip = false, abort = true } = {}) {
  const st = { stripped: 0, atIngest: null, dup: false };
  const origF = S.W.am._mergeIngestFrame.bind(S.W.am); let live = null;
  S.W.am._mergeIngestFrame = (payload, meta) => {
    if (payload?.slice && !payload.header && (payload.dels || []).length) {
      if (strip && payload.dels.some((d) => d.kill)) { st.stripped++; payload = { ...payload, dels: payload.dels.map(({ kill, claims, ...rest }) => rest) }; }
      live = { payload, meta };
    }
    return origF(payload, meta);
  };
  const origB = S.W.am._ingestStampedBatch.bind(S.W.am);
  S.W.am._ingestStampedBatch = async (role, msgs, cut, ins) => {
    if (live && !st.atIngest && role === S.wRole) {
      st.atIngest = { tomb: S.wRole.tombstones.has(X), proof: !!S.wRole.tombstones.get(X)?.kill, held: S.wRole.cacheIds.has(X) };
      if (abort) { st.dup = true; await origF(live.payload, live.meta); }
    }
    return origB(role, msgs, cut, ins);
  };
  return st;
}
{ // D1 a retraction with a signed kill that verifies at W stands when the round aborts
  let X = null;
  const { S, shared, big1, big2 } = await twoFrameScene('netnew-D1', { before: async (S, sh) => { X = sh[1]; await S.kill(S.Ln, X, 5000); } });
  const st = delFrameScene(S, X);
  await S.trigger();
  const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
  check('D1 precondition: L holds a signed kill of a shared body, and W had applied it, proof attached, when the round was aborted inside the same frame',
    !!S.lRole.tombstones.get(X)?.kill && st.dup && st.atIngest?.tomb === true && st.atIngest?.proof === true, JSON.stringify(st));
  check('D1 the round aborts and the verified retraction STANDS at W: the body stays retracted, the other three are held, L stays root',
    !!v && S.wRole.tombstones.has(X) && !S.wRole.cacheIds.has(X) && shared.filter((id) => id !== X).every((id) => S.wRole.cacheIds.has(id)) && S.lRole.isRoot === true,
    JSON.stringify({ v, tomb: S.wRole.tombstones.has(X), held: S.wRole.cacheIds.has(X), lRoot: S.lRole.isRoot }));
  check('D1 the body that frame cached AFTER the abort is removed too: W holds only its own three', !S.wRole.cacheIds.has(big1) && !S.wRole.cacheIds.has(big2) && S.wRole.cache.length === 3 && (S.wRole.merge?.pending?.entries ?? 0) === 0,
    JSON.stringify({ w: S.wRole.cache.length, pending: S.wRole.merge?.pending }));
}
{ // D2, D3 a marker with no proof is the loser's word: staged, gone on abort, applied on success
  for (const [name, abort] of [['netnew-D2', true], ['netnew-D3', false]]) {
    let X = null;
    const { S, shared } = await twoFrameScene(name, { before: async (S, sh) => { X = sh[1]; await S.kill(S.Ln, X, 5000); } });
    const st = delFrameScene(S, X, { strip: true, abort });
    await S.trigger();
    const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
    if (abort) {
      check('D2 precondition: the marker reached W with its proof stripped, and W had NOT applied it when the round was aborted (r3 had)',
        st.stripped === 1 && st.dup && st.atIngest?.tomb === false && st.atIngest?.held === true, JSON.stringify(st));
      check('D2 the round aborts and the unverified marker leaves nothing: W still holds the body, no tombstone, all four of its baseline, L stays root',
        !!v && !S.wRole.tombstones.has(X) && S.wRole.cacheIds.has(X) && S.wRole.cache.length === 4 && shared.every((id) => S.wRole.cacheIds.has(id)) && S.lRole.isRoot === true,
        JSON.stringify({ v, tomb: S.wRole.tombstones.has(X), w: S.wRole.cache.length, lRoot: S.lRole.isRoot }));
    } else {
      check('D3 the same marker on a round that completes is applied after the last frame passes: W retracts the body, L demotes',
        st.stripped === 1 && st.atIngest?.tomb === false && !v && S.wRole.tombstones.has(X) && !S.wRole.cacheIds.has(X) && S.lRole.isRoot === false,
        JSON.stringify({ st, v, tomb: S.wRole.tombstones.has(X), lRoot: S.lRole.isRoot }));
    }
  }
}
{ // R (Orion a3123073) the abort's removal keeps the two shadows in step; a malformed slice aborts, it does not throw
  const { S, shared, big1 } = await twoFrameScene('netnew-R');
  const evicted = [];
  S.W.am._taObserveEvict = (role, id) => { evicted.push(id); };       // the shadow is not built in this fixture: record the call
  let chainBefore = null;                                             // the authority flag is armed only for the abort, which is synchronous
  tapFrames(S, (n, payload) => { if (n === 2) { S.wRole.replicaChain = { marker: true }; chainBefore = S.wRole.cacheIds.has(big1); S.W.am._tombAuthority = S.W.am._tombAuthority || {}; return breakIndex(payload); } return null; });
  await S.trigger();
  const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
  check('R the body the aborted round added leaves with its shadows: the replica chain is cleared and the tombstone-authority mirror is told',
    !!v && chainBefore === true && !S.wRole.cacheIds.has(big1) && S.wRole.replicaChain === null && evicted.includes(big1) && shared.every((id) => S.wRole.cacheIds.has(id)),
    JSON.stringify({ v, chainBefore, chain: S.wRole.replicaChain, evicted: evicted.length }));
  for (const [name, bad] of [['netnew-R2', {}], ['netnew-R3', { bodies: 'x', dels: [] }]]) {
    const T2 = await twoFrameScene(name);
    let threw = null, done = false;
    const orig = T2.S.W.am._mergeIngestFrame.bind(T2.S.W.am);
    T2.S.W.am._mergeIngestFrame = async (payload, meta) => { if (payload?.slice && !payload.header && !done) { done = true; payload = { ...payload, slice: bad }; } try { return await orig(payload, meta); } catch (e) { threw = String(e?.message || e); } };
    await T2.S.trigger();
    const v2 = T2.S.logs(T2.S.W, 'merge-admission-violated')[0]?.ctx;
    check(`${name.slice(7)} a slice of shape ${JSON.stringify(bad)} aborts the round as malformed-slice and throws nothing; W keeps its four, L stays root`,
      threw === null && v2?.why === 'malformed-slice' && T2.S.wRole.cache.length === 4 && T2.S.lRole.isRoot === true, JSON.stringify({ threw, v2, w: T2.S.wRole.cache.length }));
  }
}
// ── r5 (Aster cfff56e4) ──────────────────────────────────────────────────
{ // X a normal incoming HANDOFF during a near-cap merge, with an ordinary write still retained
  for (const [name, kind] of [['netnew-X', 'HANDOFF'], ['netnew-X2', 'REPLAY_UP']]) {
    const { S, shared, big1, big2 } = await twoFrameScene(name);                // admitted at exactly the cap: 4 + 2 + 64 = 70
    S.fab.clock += 10;
    const wEnv = await buildEnvelope({ topic: S.Lt.desc, message: { k: 901 }, seq: 901, identity: author, ts: S.fab.clock });
    const hEnv = await buildEnvelope({ topic: S.Lt.desc, message: { k: 902 }, seq: 902, identity: author, ts: S.fab.clock });
    const from = idHex(S.Lt.publisher);
    let wrote = null, spokenAtImport = null;
    crossAwait(S, async () => {
      wrote = await pubAtW(S, JSON.stringify(wEnv));
      spokenAtImport = S.W.am._mergeRoomSpoken(S.wRole);
      const payload = { topicId: idHex(S.Lt.topicId), from, msgs: [{ msgId: hEnv.msgId, json: JSON.stringify(hEnv), publishTs: S.fab.clock, seq: 902 }], dels: [] };
      if (kind === 'HANDOFF') await S.W.am._onHandoff(payload, { targetId: S.W.id, isTerminal: true, hopCount: 1, fromId: from });
      else await S.W.am._syncIngest(payload, { targetId: S.W.id }, 'REPLAY_UP');
    });
    await S.trigger();
    const refusedRoom = S.logs(S.W, 'refused-merge-room')[0]?.ctx;
    const hacks = S.frames('pubsub:handoffack');
    check(`${name.slice(7)} precondition (${kind}): the import arrived inside frame 1's await, after an accepted ordinary write, with the round still owed one body`,
      wrote !== null && !!spokenAtImport && spokenAtImport.entries === (MERGE_WRITE_RESERVE_ENTRIES - 1) + 1 + 1, JSON.stringify({ wrote, spokenAtImport }));
    check(`${name.slice(7)} the ${kind} body is refused at the cache commit: not cached, ${kind === 'HANDOFF' ? 'NO HANDOFFACK (the leaver retries elsewhere)' : 'nothing applied'}`,
      !!refusedRoom && !S.wRole.cacheIds.has(hEnv.msgId) && (kind !== 'HANDOFF' || hacks.length === 0), JSON.stringify({ refusedRoom, held: S.wRole.cacheIds.has(hEnv.msgId), hacks: hacks.length }));
    check(`${name.slice(7)} the merge COMPLETES and the ordinary write is still held: W has its four, both of L's bodies and the write, inside its cap; L demotes`,
      S.lRole.isRoot === false && shared.every((id) => S.wRole.cacheIds.has(id)) && S.wRole.cacheIds.has(big1) && S.wRole.cacheIds.has(big2) && S.wRole.cacheIds.has(wEnv.msgId) && S.wRole.cache.length === 7 && S.wRole.cache.length <= CAP,
      JSON.stringify({ lRoot: S.lRole.isRoot, w: S.wRole.cache.length, hasWrite: S.wRole.cacheIds.has(wEnv.msgId) }));
  }
  // control: with room to spare the same HANDOFF is taken and acknowledged
  const { S } = await twoFrameScene('netnew-X3', { wOpts: { replayCacheSize: CAP + 4 } });
  S.fab.clock += 10;
  const hEnv = await buildEnvelope({ topic: S.Lt.desc, message: { k: 903 }, seq: 903, identity: author, ts: S.fab.clock });
  const from = idHex(S.Lt.publisher);
  crossAwait(S, async () => { await S.W.am._onHandoff({ topicId: idHex(S.Lt.topicId), from, msgs: [{ msgId: hEnv.msgId, json: JSON.stringify(hEnv), publishTs: S.fab.clock, seq: 903 }], dels: [] }, { targetId: S.W.id, isTerminal: true, hopCount: 1, fromId: from }); });
  await S.trigger();
  check('X3 control: with four entries of room beyond the reservation the same HANDOFF is cached, and the merge still completes',
    S.wRole.cacheIds.has(hEnv.msgId) && S.logs(S.W, 'refused-merge-room').length === 0 && S.lRole.isRoot === false, JSON.stringify({ held: S.wRole.cacheIds.has(hEnv.msgId), lRoot: S.lRole.isRoot }));
}
{ // Y a terminal manifest that fails leaves a staged bare marker unapplied
  let X = null;
  const { S, shared } = await twoFrameScene('netnew-Y', { before: async (S, sh) => { X = sh[1]; await S.kill(S.Ln, X, 5000); } });
  let stripped = 0, terminal = 0;
  const orig = S.W.am._mergeIngestFrame.bind(S.W.am);
  S.W.am._mergeIngestFrame = (payload, meta) => {
    if (payload?.slice && !payload.header) {
      if ((payload.dels || []).some((d) => d.kill)) { stripped++; payload = { ...payload, dels: payload.dels.map(({ kill, claims, ...rest }) => rest) }; }
      if (!payload.more && payload.manifest) { terminal++; payload = { ...payload, manifest: { ...payload.manifest, hash: 'f'.repeat(64) } }; }   // the terminal manifest does not verify
    }
    return orig(payload, meta);
  };
  await S.trigger();
  const acked = S.logs(S.W, 'merge-acked')[0]?.ctx, dropped = S.logs(S.W, 'merge-staged-dels-dropped')[0]?.ctx;
  check('Y precondition: every frame passed its own checks, the bare marker was staged, and the terminal manifest hash did not verify, so W acked SHORT',
    stripped === 1 && terminal === 1 && !!acked && acked.full === false && S.logs(S.W, 'merge-admission-violated').length === 0, JSON.stringify({ stripped, terminal, acked }));
  check('Y the staged bare marker was NOT applied: W still holds the body, there is no tombstone, and L stays root (r4 applied it before checking the manifest)',
    !!dropped && dropped.n === 1 && S.wRole.cacheIds.has(X) && !S.wRole.tombstones.has(X) && shared.every((id) => S.wRole.cacheIds.has(id)) && S.lRole.isRoot === true,
    JSON.stringify({ dropped, held: S.wRole.cacheIds.has(X), tomb: S.wRole.tombstones.has(X), lRoot: S.lRole.isRoot }));
}
{ // Z one id as both a body and a deletion in the manifest
  let X = null;
  const { S, shared, big1 } = await twoFrameScene('netnew-Z', { before: async (S, sh) => { X = sh[1]; await S.kill(S.Ln, X, 5000); } });
  let hit = false;
  const orig = S.W.am._mergeIngestFrame.bind(S.W.am);
  S.W.am._mergeIngestFrame = (payload, meta) => {
    if (payload?.slice && !payload.header && (payload.dels || []).length && !hit) {
      hit = true;                                                       // the deletion now names a body an EARLIER frame carried
      payload = { ...payload, dels: payload.dels.map(({ kill, claims, ...rest }) => ({ ...rest, msgId: big1 })), slice: { ...payload.slice, dels: [big1] } };
    }
    return orig(payload, meta);
  };
  await S.trigger();
  const v = S.logs(S.W, 'merge-admission-violated')[0]?.ctx;
  check('Z a manifest naming one id as a body AND a deletion is refused before the frame changes anything: no tombstone for it, W back to its four, L stays root',
    hit && v?.why === 'manifest-body-and-del' && !S.wRole.tombstones.has(big1) && !S.wRole.cacheIds.has(big1) && S.wRole.cache.length === 4 && shared.every((id) => S.wRole.cacheIds.has(id)) && S.lRole.isRoot === true,
    JSON.stringify({ hit, v, w: S.wRole.cache.length, lRoot: S.lRole.isRoot }));
}
{ // Z2, Z3 (Orion 0b6f60b5) a deletion id twice; a terminal manifest that is not the header's
  let X = null;
  const A = await twoFrameScene('netnew-Z2', { before: async (S, sh) => { X = sh[1]; await S.kill(S.Ln, X, 5000); } });
  let hit = false;
  const origA = A.S.W.am._mergeIngestFrame.bind(A.S.W.am);
  A.S.W.am._mergeIngestFrame = (payload, meta) => {
    if (payload?.header) payload = { ...payload, header: { ...payload.header, dels: (payload.header.dels | 0) + 1 } };   // room for the second copy, so the count check is not what refuses it
    else if (payload?.slice && (payload.dels || []).length && !hit) { hit = true; payload = { ...payload, dels: [...payload.dels, payload.dels[0]], slice: { ...payload.slice, dels: [...payload.slice.dels, payload.slice.dels[0]] } }; }
    return origA(payload, meta);
  };
  await A.S.trigger();
  const vA = A.S.logs(A.S.W, 'merge-admission-violated')[0]?.ctx;
  check('Z2 a manifest naming one deletion id twice is refused before the frame changes anything; W holds the body, L stays root',
    hit && vA?.why === 'manifest-duplicate' && A.S.wRole.cacheIds.has(X) && !A.S.wRole.tombstones.has(X) && A.S.lRole.isRoot === true, JSON.stringify({ hit, vA }));
  const B = await twoFrameScene('netnew-Z3');
  const hdr = B.S.logs; let headerHash = null, sawHeader = false;
  const origB = B.S.W.am._mergeIngestFrame.bind(B.S.W.am);
  B.S.W.am._mergeIngestFrame = (payload, meta) => { if (payload?.header) { sawHeader = true; headerHash = payload.header.hash; payload = { ...payload, header: { ...payload.header, hash: 'a'.repeat(64) } }; } return origB(payload, meta); };
  await B.S.trigger(); void hdr;
  const ackB = B.S.logs(B.S.W, 'merge-acked')[0]?.ctx;
  check('Z3 a terminal manifest that hashes differently from the one the header promised is acked SHORT, and L stays root',
    sawHeader && typeof headerHash === 'string' && !!ackB && ackB.full === false && B.S.lRole.isRoot === true, JSON.stringify({ sawHeader, hasHash: typeof headerHash, ackB, lRoot: B.S.lRole.isRoot }));
}
{ // Y2, Y3 (r6, Aster d2fa56e7) the round ends while the markers are being planned; and what a failed round shows the cache and the app
  for (const [name, how] of [['netnew-Y2', 'timeout-during-plan'], ['netnew-Y3', 'bad-hash']]) {
    let X = null;
    const { S, shared } = await twoFrameScene(name, { before: async (S, sh) => { X = sh[1]; await S.kill(S.Ln, X, 5000); } });
    let stripped = 0, kills = 0, planned = 0, fanned = 0;
    const origF = S.W.am._mergeIngestFrame.bind(S.W.am);
    S.W.am._mergeIngestFrame = (payload, meta) => {
      if (payload?.slice && !payload.header) {
        if ((payload.dels || []).some((d) => d.kill)) { stripped++; payload = { ...payload, dels: payload.dels.map(({ kill, claims, ...rest }) => rest) }; }
        if (how === 'bad-hash' && !payload.more && payload.manifest) payload = { ...payload, manifest: { ...payload.manifest, hash: 'f'.repeat(64) } };
      }
      return origF(payload, meta);
    };
    const origK = S.W.am._applyKill.bind(S.W.am); S.W.am._applyKill = (role, t, m, ...x) => { if (m?.msgId === X) kills++; return origK(role, t, m, ...x); };
    const origFan = S.W.am._fanout.bind(S.W.am); S.W.am._fanout = (role, m, ...x) => { if (m?.del && m.msgId === X) fanned++; return origFan(role, m, ...x); };
    const origP = S.W.am._mergePlanStaged.bind(S.W.am);
    S.W.am._mergePlanStaged = async (role, t, p) => {
      planned++;
      const out = await origP(role, t, p);
      if (how === 'timeout-during-plan') role.sync.openPulls.clear();   // the sweep times the pull out while the plan awaits
      return out;
    };
    await S.trigger();
    check(`${name.slice(7)} precondition (${how}): the bare marker was staged and planned, and the round then failed`,
      stripped === 1 && planned === 1 && (how === 'bad-hash' ? S.logs(S.W, 'merge-acked')[0]?.ctx?.full === false : S.logs(S.W, 'merge-acked').length === 0), JSON.stringify({ stripped, planned, acked: S.logs(S.W, 'merge-acked')[0]?.ctx }));
    check(`${name.slice(7)} neither the cache nor the app saw a provisional deletion: _applyKill never ran for it, no delete was fanned out, the body is held, there is no tombstone`,
      kills === 0 && fanned === 0 && S.wRole.cacheIds.has(X) && !S.wRole.tombstones.has(X) && shared.every((id) => S.wRole.cacheIds.has(id)), JSON.stringify({ kills, fanned, held: S.wRole.cacheIds.has(X), tomb: S.wRole.tombstones.has(X) }));
  }
}
{ // Y4 (r6) nothing is awaited between the verdict and the ack
  const src = (await import('node:fs')).readFileSync(new URL('../src/pubsub/mergeMachine.js', import.meta.url), 'utf8');
  const from = src.indexOf('NO AWAIT FROM HERE TO THE ACK'), to = src.indexOf("p.state = 'acked'", from);
  const between = from > 0 && to > from ? src.slice(from, to).split('\n').filter((l) => !/^\s*\/\//.test(l)).join('\n') : null;
  check('Y4 the source between the terminal verdict and the ack contains no await', between !== null && !/\bawait\b/.test(between), between === null ? 'markers not found' : 'an await is present');
}
{ // M the case that motivated the fix, at scale, on the default cap
  const S = await splitScene('netnew-M');
  for (let k = 0; k < 481; k++) await S.stamp(S.W, 1000 + k);
  for (const c of S.wRole.cache) S.Ln.am._cachePush(S.lRole, { msgId: c.msgId, publishTs: c.publishTs, json: c.json, seq: c.seq });
  const own = await S.stamp(S.Ln, 5000);
  await S.trigger();
  const admitted = S.logs(S.W, 'merge-admitted')[0]?.ctx, refused = S.logs(S.W, 'refused-capacity')[0]?.ctx;
  check('M 481 shared + 1 on the default cap (4.174.0: 481 + 482 + 64 = 1027 > 1024, refused) is ADMITTED, the index carried and counted',
    !!admitted && !refused && admitted.shared === 481 && admitted.netBodies === 1, JSON.stringify({ admitted, refused }));
  check('M L demotes and W holds all 482', S.lRole.isRoot === false && S.wRole.cache.length === 482 && S.wRole.cacheIds.has(own), JSON.stringify({ lRoot: S.lRole.isRoot, w: S.wRole.cache.length }));
}
{ // N a full index of CACHE_MAX keys fits the routed packing budget
  const keys = Array.from({ length: CACHE_MAX }, () => admitKey(randomBytes(32).toString('hex')));
  const header = { bodies: CACHE_MAX, dels: 0, bytes: 16 * 1024 * 1024, hash: 'f'.repeat(64), idx: keys };
  const size = utf8Bytes(JSON.stringify({ topicId: '89' + 'f'.repeat(64), corr: 'f'.repeat(32), header }));
  check(`N a ${CACHE_MAX}-key header is ${size} bytes, inside WIRE_PACK_BODY (${WIRE_PACK_BODY})`, size <= WIRE_PACK_BODY, String(size));
}
{ // H byte cap
  const { refused, admitted } = await scene('netnew-H', 5, 1, { wOpts: { replayCacheBytes: 512 * 1024 } });
  check('H the byte cap still binds: a W whose byte cap cannot hold the 1 MiB reserve refuses even a net-new count that fits',
    !!refused && !admitted && refused.netBodies === 1, JSON.stringify({ refused }));
}

console.log(`\nfence_merge_admission_net_new: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
