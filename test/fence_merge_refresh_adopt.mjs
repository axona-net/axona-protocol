#!/usr/bin/env node
// =====================================================================
// fence_merge_refresh_adopt.mjs — a merge of two roots carries a LATER
// PUBLICATION of an id both hold from the loser to the winner.
//
// Republish r6 stage B (axona-docs architecture/Republish-Extends-The-Hold-
// v0.5.md; Orion 5c38dd1f, Aster 4954eaff and 4a9615f7).
//
// Both roots hold message X. L's copy was signed later (a refresh that
// reached L during the split). Before this change W answered `held` for X
// and kept its older copy: the refresh was lost at the merge.
//
//   - which copy is later is the publisher's SIGNED time alone; the two
//     roots' stamps are two clocks and are not compared;
//   - W takes L's later copy PRIVATELY while the round runs: its cache, its
//     subscribers and its application see nothing;
//   - at COMPLETION W installs it under W's NEXT stamp and seq and passes it
//     down, once;
//   - a round that does not complete leaves W's original copy and delivers
//     nothing more;
//   - the copy keeps the hold L gave it: W's stamp orders it, L's stamp
//     bounds its 24 hours (a merge must not renew a hold).
//
// Run: node test/fence_merge_refresh_adopt.mjs
// =====================================================================
import { splitScene, idHex } from './lib/mergeFixture.mjs';
import { TTL_MS } from '../src/pubsub/constants.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const entry = (role, id) => role.cache.filter((c) => c.msgId === id);
const signedTs = (e) => JSON.parse(e.json).ts;

console.log('fence_merge_refresh_adopt: a merge carries the later publication of a both-held id');

// W and L both hold X. `first` is stamped first, so the other's copy is signed later.
async function scene(name, { laterAt = 'L', wStamp = null, tap = null, on = true } = {}) {
  const S = await splitScene(name, { wOpts: { republishRefresh: on }, lOpts: { republishRefresh: on } });
  await S.stamp(S.W, 1);                                   // W's own history
  let x;
  if (laterAt === 'L') { x = await S.stamp(S.W, 7); await S.stamp(S.Ln, 7); }
  else                 { x = await S.stamp(S.Ln, 7); await S.stamp(S.W, 7); }
  await S.stamp(S.Ln, 2);                                  // L's own history, so the round carries a body W lacks
  const w0 = entry(S.wRole, x)[0], l0 = entry(S.lRole, x)[0];
  if (wStamp === 'higher') { w0.publishTs = l0.publishTs + 60_000; S.wRole.lastTs = Math.max(S.wRole.lastTs, w0.publishTs); }
  const seen = { fanout: 0, app: 0 };
  const f0 = S.W.am._fanout.bind(S.W.am), d0 = S.W.am._deliverToApp.bind(S.W.am);
  S.W.am._fanout = (role, msg, ...r) => { if (msg?.msgId === x) seen.fanout++; return f0(role, msg, ...r); };
  S.W.am._deliverToApp = (t, json, id, ...r) => { if (id === x) seen.app++; return d0(t, json, id, ...r); };
  const before = { wJson: w0.json, wTs: w0.publishTs, wSeq: w0.seq, lJson: l0.json, lTs: l0.publishTs, lastTs: S.wRole.lastTs, seq: S.wRole.seq };
  if (tap) S.fab.tap = tap;
  await S.trigger();
  return { S, x, before, seen, acked: S.logs(S.W, 'merge-acked')[0]?.ctx };
}

{ // 1 — L later, W's root stamp the LOWER (the ordinary split)
  const { S, x, before, seen, acked } = await scene('refresh-adopt-1');
  const e = entry(S.wRole, x);
  check('1 the round acks full and L demotes', !!acked && acked.full === true && S.lRole.isRoot === false, JSON.stringify(acked));
  check('1 W holds ONE entry for X, and it is L\'s later publication', e.length === 1 && e[0].json === before.lJson, JSON.stringify({ n: e.length, same: e[0]?.json === before.wJson }));
  check('1 under W\'s NEXT stamp and seq', e.length === 1 && e[0].publishTs > before.lastTs && e[0].seq > before.seq && S.wRole.lastTs === Math.max(...S.wRole.cache.map((c) => c.publishTs)), JSON.stringify({ ts: e[0]?.publishTs, lastTs: before.lastTs, seq: e[0]?.seq, seq0: before.seq }));
  check('1 passed down ONCE and delivered to W\'s application ONCE', seen.fanout === 1 && seen.app === 1, JSON.stringify(seen));
  check('1 W\'s byte count is that of its entries', S.wRole.cacheBytes === S.wRole.cache.reduce((t, c) => t + c.bytes, 0));
  check('1 the copy keeps the hold L gave it', e.length === 1 && e[0].holdTs === before.lTs, JSON.stringify({ holdTs: e[0]?.holdTs, lTs: before.lTs }));
  // the hold ends 24 h after L's stamp, though W's stamp is younger and a young entry sits before it
  if (e.length === 1) {
    const at = before.lTs + TTL_MS + 1;
    for (const c of S.wRole.cache) if (c.msgId !== x) c.publishTs = at - 1000;      // every other entry is young at `at`
    S.W.am._expireCache(S.wRole, at);
    check('1 it expires 24 h after L\'s stamp, behind younger entries', entry(S.wRole, x).length === 0 && S.wRole.cacheIds.has(x) === false && S.wRole.cache.length >= 1, JSON.stringify({ left: entry(S.wRole, x).length, cache: S.wRole.cache.length }));
    check('1 and the byte count follows', S.wRole.cacheBytes === S.wRole.cache.reduce((t, c) => t + c.bytes, 0));
  }
}
{ // 2 — L later, W's root stamp the HIGHER: the stamps are not compared
  const { S, x, before, seen, acked } = await scene('refresh-adopt-2', { wStamp: 'higher' });
  const e = entry(S.wRole, x);
  check('2 W\'s root stamp higher: the round acks full', !!acked && acked.full === true && S.lRole.isRoot === false, JSON.stringify(acked));
  check('2 W still ends with L\'s later publication, one entry, at a stamp above its own old one', e.length === 1 && e[0].json === before.lJson && e[0].publishTs > before.wTs, JSON.stringify({ n: e.length, ts: e[0]?.publishTs, wTs: before.wTs }));
  check('2 passed down once', seen.fanout === 1 && seen.app === 1, JSON.stringify(seen));
}
{ // 5 — the round is acked but never completes: W keeps its original, privately staged copy unseen
  const { S, x, before, seen, acked } = await scene('refresh-adopt-5', { tap: (j) => (j.type === 'pubsub:sub' && j.payload?.merge ? null : j) });
  const e = entry(S.wRole, x);
  check('5 the round was acked full', !!acked && acked.full === true, JSON.stringify(acked));
  check('5 not completed: W holds its ORIGINAL copy at its original stamp', e.length === 1 && e[0].json === before.wJson && e[0].publishTs === before.wTs, JSON.stringify({ n: e.length }));
  check('5 nothing passed down, nothing delivered', seen.fanout === 0 && seen.app === 0, JSON.stringify(seen));
}
{ // 14 — ONE envelope under two roots' stamps: one publication
  const S = await splitScene('refresh-adopt-14', { wOpts: { republishRefresh: true }, lOpts: { republishRefresh: true } });
  await S.stamp(S.W, 1);
  const x = await S.stamp(S.W, 7);
  const w0 = entry(S.wRole, x)[0];
  S.fab.clock += 10;
  await S.Ln.handlers.get('pubsub:pub')({ topicId: idHex(S.Lt.topicId), json: w0.json }, S.meta(S.Ln)); await S.fab.settle();
  await S.stamp(S.Ln, 2);
  const l0 = entry(S.lRole, x)[0];
  let fan = 0; const f0 = S.W.am._fanout.bind(S.W.am); S.W.am._fanout = (role, msg, ...r) => { if (msg?.msgId === x) fan++; return f0(role, msg, ...r); };
  await S.trigger();
  const acked = S.logs(S.W, 'merge-acked')[0]?.ctx, e = entry(S.wRole, x);
  check('14 L holds the same envelope under its own, later stamp', !!l0 && l0.json === w0.json && l0.publishTs > w0.publishTs);
  check('14 the round acks full', !!acked && acked.full === true, JSON.stringify(acked));
  check('14 W keeps its copy at its stamp; nothing is passed down', e.length === 1 && e[0].publishTs === w0.publishTs && e[0].seq === w0.seq && fan === 0, JSON.stringify({ n: e.length, fan }));
}
{ // 15 — W holds the LATER publication: it keeps it
  const { S, x, before, seen, acked } = await scene('refresh-adopt-15', { laterAt: 'W' });
  const e = entry(S.wRole, x);
  check('15 W newer, L older: the round acks full', !!acked && acked.full === true && S.lRole.isRoot === false, JSON.stringify(acked));
  check('15 W keeps its later copy at its stamp; nothing passed down', e.length === 1 && e[0].json === before.wJson && e[0].publishTs === before.wTs && signedTs(e[0]) > JSON.parse(before.lJson).ts && seen.fanout === 0 && seen.app === 0, JSON.stringify({ n: e.length, seen }));
}
{ // OFF — the switch off (the default): a both-held id is `held`, as before this work
  const { S, x, before, seen, acked } = await scene('refresh-adopt-off', { on: false });
  const e = entry(S.wRole, x);
  check('OFF the round acks full and L demotes', !!acked && acked.full === true && S.lRole.isRoot === false, JSON.stringify(acked));
  check('OFF W keeps its own copy at its stamp; nothing passed down', e.length === 1 && e[0].json === before.wJson && e[0].publishTs === before.wTs && seen.fanout === 0 && seen.app === 0, JSON.stringify({ n: e.length, seen }));
}

console.log(`\nfence_merge_refresh_adopt: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
