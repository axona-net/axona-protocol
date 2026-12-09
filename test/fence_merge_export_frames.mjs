#!/usr/bin/env node
// =====================================================================
// fence_merge_export_frames.mjs — 4.170.0 (David 2026-12-09: "We need to do
// the merge export ... all cache transfers must be chunked when necessary").
//
// THE MERGE EXPORT LEAVES IN FRAMES UNDER THE 64 KiB WIRE CEILING. It was the
// one cache transfer 4.169.0 did not cut: a data frame was packed to 96 KiB
// of characters, and a 66,296-byte frame was read on testnet on 2026-12-09.
//
// Scene: a root holding 40 bodies of 20 KiB, one 60,000-character body, and
// 12 bodies of three-byte characters (a character count reads those a third
// of their wire size). The winner pulls every frame by cursor.
//
// Checks: every frame's body is at or under WIRE_BODY_MAX; frames of several
// entries stay at or under the frame target; every body arrives once, in
// export order, with cursor continuity; the terminal frame carries the
// manifest; and the timing numbers: version 1, the new bound inside an old
// node's limits and the old bound inside a new node's.
//
// Mutant (red): pack to REPLAY_CHUNK_BYTES again → 1 and 2 fail.
// Run: node test/fence_merge_export_frames.mjs
// =====================================================================
import { MERGE_FRAME_BYTES, MERGE_TIMING_VERSION, MERGE_TIMEOUT_MS, MERGE_A_MIN_MS, MERGE_A_MAX_MS, MERGE_F_MAX, EXPORT_BYTES_MAX, REPLAY_CHUNK_BYTES } from '../src/pubsub/constants.js';
import { wireBodyBytes, WIRE_BODY_MAX, WIRE_FRAME_CEILING, WIRE_FRAME_TARGET } from '../src/transport/wire.js';
import { realTopic, makeManagerAt, idHex, author } from './lib/mergeFixture.mjs';
import { buildEnvelope } from '../src/pubsub/envelope.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
console.log('fence_merge_export_frames: the merge export leaves in frames under the 64 KiB wire ceiling');

const L = await realTopic('export-frames');
const meta = (ctx, from) => ({ targetId: ctx.self, isTerminal: true, hopCount: 1, fromId: idHex(from) });
const ctx = makeManagerAt(L.self, { extra: { replayCacheBytes: 64 * 1024 * 1024 } });
const role = ctx.rc.become(L.topicId, 'sub-terminal');
const ids = []; let k = 0;
const seed = async (pad) => {
  k++;
  const env = await buildEnvelope({ topic: L.desc, message: { k, pad }, seq: k, identity: author, ts: ctx.clock.t });
  ctx.am._cachePush(role, { msgId: env.msgId, publishTs: 1_000_000 + k, json: JSON.stringify(env), seq: k });
  ids.push(env.msgId);
};
for (let i = 0; i < 40; i++) await seed('x'.repeat(20 * 1024));
await seed('y'.repeat(60_000));
for (let i = 0; i < 12; i++) await seed('好'.repeat(4000));      // 4,000 characters, 12,000 bytes on the wire

ctx.am._mergeCandidate(L.topicId, idHex(L.near), 3, 'verify-closer');
const offer = ctx.routed.find((r) => r.type === 'pubsub:mergeoffer');
const corr = offer.payload.corr;
const pull = (cursor) => ctx.am._onPullUp({ topicId: idHex(L.topicId), corr, parentId: idHex(L.near), winnerEpoch: 3, cursor, sinceHw: 0, timing: offer.payload.timing }, meta(ctx, L.near));
const replays = () => ctx.routed.filter((r) => r.type === 'pubsub:replayup' && r.payload.corr === corr);
pull(null); for (let i = 0; i < 6; i++) await new Promise((r) => setImmediate(r));
let cursor = 'h'; const frames = [];
for (let g = 0; g < 400; g++) {
  pull(cursor);
  const f = replays()[replays().length - 1];
  if (!f || f.payload.cursor !== cursor) break;
  frames.push(f.payload);
  if (!f.payload.more) break;
  cursor = f.payload.lastCursor;
}
const sizes = frames.map((f) => wireBodyBytes(f));
const biggest = Math.max(...sizes);
check(`1 ${frames.length} data frames; the largest body is ${biggest} bytes, at or under ${WIRE_BODY_MAX} (the ${WIRE_FRAME_CEILING}-byte ceiling less its reserve)`, frames.length > 10 && sizes.every((b) => b <= WIRE_BODY_MAX), `largest ${biggest}`);
const multi = frames.filter((f) => f.msgs.length > 1);
check(`2 frames of several bodies stay at or under the ${WIRE_FRAME_TARGET}-byte target`, multi.length > 0 && multi.every((f) => wireBodyBytes(f) <= WIRE_FRAME_TARGET), `largest multi ${Math.max(0, ...multi.map((f) => wireBodyBytes(f)))}`);
const got = frames.flatMap((f) => f.msgs.map((m) => m.msgId));
check('3 every body arrives once, in export order', got.length === ids.length && got.join() === ids.join(), `${got.length} of ${ids.length}`);
check('4 cursor continuity, and only the last frame is terminal', frames.every((f, i) => (i === 0 ? f.cursor === 'h' : f.cursor === frames[i - 1].lastCursor)) && frames.slice(0, -1).every((f) => f.more === true) && frames[frames.length - 1].more === false);
check('5 the terminal frame carries the manifest counts and hash', frames[frames.length - 1].manifest?.bodies === ids.length && typeof frames[frames.length - 1].manifest?.hash === 'string');
check('6 the 60,000-character body rides alone, under the ceiling', frames.some((f) => f.msgs.length === 1 && f.msgs[0].msgId === ids[40] && wireBodyBytes(f) <= WIRE_BODY_MAX));
check('7 a frame of three-byte characters is budgeted by bytes: none passes the target', frames.filter((f) => f.msgs.some((m) => ids.indexOf(m.msgId) > 40)).every((f) => wireBodyBytes(f) <= WIRE_FRAME_TARGET));
// The timing numbers.
const OLD_A = 191000, OLD_A_MAX = 764000;
check(`8 the frame is ${MERGE_FRAME_BYTES} bytes, under the ceiling and under the old ${REPLAY_CHUNK_BYTES}; F_MAX follows it`, MERGE_FRAME_BYTES < WIRE_FRAME_CEILING && MERGE_FRAME_BYTES < REPLAY_CHUNK_BYTES && MERGE_F_MAX === Math.ceil(EXPORT_BYTES_MAX / MERGE_FRAME_BYTES) + 1);
check(`9 the timing version is still 1 and the new bound (${MERGE_TIMEOUT_MS} ms) is one an old node accepts (5,000 to ${OLD_A_MAX})`, MERGE_TIMING_VERSION === 1 && MERGE_TIMEOUT_MS >= 5000 && MERGE_TIMEOUT_MS <= OLD_A_MAX);
check(`10 the old bound (${OLD_A} ms) is one a new node accepts (${MERGE_A_MIN_MS} to ${MERGE_A_MAX_MS})`, OLD_A >= MERGE_A_MIN_MS && OLD_A <= MERGE_A_MAX_MS && ctx.am._mergeTimingAccepted({ version: 1, A: OLD_A, E: offer.payload.timing.E }) === true);

console.log(`\nfence_merge_export_frames: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
