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
// Mutants (each red): ignore the index (old count) → A; no length check → D;
// no format check → E; no duplicate check → F; no frame check against the
// index → G, G2; abort without removing what the round added → G2; no overrun check → I.
// Run: node test/fence_merge_admission_net_new.mjs
// =====================================================================
import { MERGE_WRITE_RESERVE_ENTRIES, CACHE_MAX, admitKey } from '../src/pubsub/constants.js';
import { utf8Bytes, WIRE_PACK_BODY } from '../src/transport/wire.js';
import { randomBytes } from 'node:crypto';
import { splitScene } from './lib/mergeFixture.mjs';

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
