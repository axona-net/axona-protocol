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
//
// Mutant (red): drop the `covered(id)` term from the retained count in
// mergeMachine._mergeIngestFrame → A fails (short, L stays root).
// Run: node test/fence_merge_latest_only_retained.mjs
// =====================================================================
import { splitScene } from './lib/mergeFixture.mjs';
import { METRIC_NAMESPACE } from '../src/pubsub/metrics.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };

console.log('fence_merge_latest_only_retained: a superseded metric snapshot counts as retained when a newer one is held');

const METRIC = (tag) => `${METRIC_NAMESPACE}${'0'.repeat(60)}${tag}`;   // isMetricTopicName is a prefix test

/** order: 'l-older' stamps L first (older), 'l-newer' stamps W first. lose(S) runs just before the ack. */
async function scene(name, order, lose = () => {}) {
  const S = await splitScene(name);
  let lBody, wBody;
  if (order === 'l-older') { lBody = await S.stamp(S.Ln, 1); wBody = await S.stamp(S.W, 2); }
  else { wBody = await S.stamp(S.W, 1); lBody = await S.stamp(S.Ln, 2); }
  const orig = S.W.am._mergeManifestHash.bind(S.W.am);
  S.W.am._mergeManifestHash = async (bodies, dels) => { lose(S); return orig(bodies, dels); };
  await S.trigger();
  return {
    S, lBody, wBody,
    acked: S.logs(S.W, 'merge-acked')[0]?.ctx,
    short: S.logs(S.Ln, 'merge-ack-short')[0]?.ctx,
  };
}

{ // A — the defect
  const { S, lBody, wBody, acked, short } = await scene(METRIC('a1'), 'l-older');
  const pre = S.wRole.latestOnly === true && S.lRole.latestOnly === true;
  check('A precondition: both roles are latest-only (metric topic)', pre, JSON.stringify({ w: S.wRole.latestOnly, l: S.lRole.latestOnly }));
  check('A L offers an older snapshot: ack full (retained 1 of 1), no ack-short, L demotes',
    !!acked && acked.full === true && acked.retained === 1 && acked.bodies === 1 && !short && S.lRole.isRoot === false,
    JSON.stringify({ acked, short, lRoot: S.lRole.isRoot }));
  check('A W still holds only its newest snapshot (the older one is not cached)',
    S.wRole.cacheIds.has(wBody) && !S.wRole.cacheIds.has(lBody), JSON.stringify(S.wRole.cache.map((c) => c.msgId.slice(0, 8))));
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

console.log(`\nfence_merge_latest_only_retained: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
