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
// THE FIX: the loser's header carries `idx`, the export's body ids as 12-hex
// prefixes. W counts the prefixes it holds as shared, and admits on
// baselineN + (bodies - shared) + reserve, and on its bytes net of its own
// stored bytes for the shared bodies. No index, a short index, or a malformed
// one keeps the old count. The reserve and both caps are unchanged.
//
// W's cap here: replayCacheSize = 64 + 6, so W admits only when baseline +
// net-new bodies <= 6.
//   [A] shared history that fits: W holds 5; L holds the same 5 and 1 more.
//       Old count 5 + 6 = 11 > 6, refused; net-new 5 + 1 = 6, admitted. L
//       demotes, W holds all 6, and W's cache is within its cap.
//   [B] oversized stays refused: W 5 shared, L 5 shared + 3 more: 5 + 3 = 8 > 6.
//   [C] an old loser (no index): the shared case of A is refused, as 4.174.0.
//   [D] a short index (the net-new prefix dropped): ignored, refused as 4.174.0.
//   [E] a malformed prefix (an upper-case copy of a shared one): ignored, refused
//       as 4.174.0.
//   [F] the byte cap still binds: shared history that fits by count, at a W
//       whose byte cap is too small for the reserve: refused.
//   [G] the 48-bit prefix collision bound: two random caches of 1024 ids
//       share no prefix (a check on the constant, not on the code).
//
// Mutants (each red): ignore the index (old count) → A; subtract shared even
// when the index length differs → D; skip the prefix format check → E.
// Run: node test/fence_merge_admission_net_new.mjs
// =====================================================================
import { randomBytes } from 'node:crypto';
import { MERGE_WRITE_RESERVE_ENTRIES, ADMIT_INDEX_PREFIX } from '../src/pubsub/constants.js';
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
  check('D a short index (the net-new prefix dropped, so it would read as all shared) is ignored: refused on the whole-export count',
    !!refused && !admitted && refused.shared === 0, JSON.stringify({ refused }));
}
{ // E
  const { refused, admitted } = await scene('netnew-E', 5, 1, { tapHeader: (h) => { h.idx = [...h.idx]; const k = h.idx.length - 1; h.idx[k] = h.idx[0].toUpperCase(); return h; } });
  check('E a malformed prefix (the net-new one replaced by a shared one in upper case) is ignored: refused on the whole-export count',
    !!refused && !admitted && refused.shared === 0, JSON.stringify({ refused }));
}
{ // F
  const { refused, admitted } = await scene('netnew-F', 5, 1, { wOpts: { replayCacheBytes: 512 * 1024 } });
  check('F the byte cap still binds: a W whose byte cap cannot hold the 1 MiB reserve refuses even a net-new count that fits',
    !!refused && !admitted && refused.netBodies === 1, JSON.stringify({ refused }));
}
{ // G
  const a = new Set(), b = new Set();
  for (let k = 0; k < 1024; k++) { a.add(randomBytes(32).toString('hex').slice(0, ADMIT_INDEX_PREFIX)); b.add(randomBytes(32).toString('hex').slice(0, ADMIT_INDEX_PREFIX)); }
  let both = 0; for (const p of a) if (b.has(p)) both++;
  check(`G two random caches of 1024 ids share no ${ADMIT_INDEX_PREFIX}-hex prefix`, both === 0 && a.size === 1024 && b.size === 1024, JSON.stringify({ both }));
}

console.log(`\nfence_merge_admission_net_new: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
