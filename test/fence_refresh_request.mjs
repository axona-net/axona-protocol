#!/usr/bin/env node
// =====================================================================
// fence_refresh_request.mjs — the AUTHOR-BOUND refresh request
// (axona-docs architecture/Republish-Extends-The-Hold-v0.7.md; David
// 2026-12-29: "Go with Aster's author-bound refresh request").
//
// A later-signed copy of a held message is a retry. It becomes a refresh
// only when the author's signed REQUEST rides with it: same key, naming
// that exact publication (msgId, pubTs, pubSeq) on this topic, later than
// the request the entry last took. These scenes are the note's tests that
// the older fences do not already carry. The numbers are the note's.
//
//   3, 4   the same pair at both roots, the merge, the pair again
//   5, 6   a request for another envelope; a request by another key
//   8      a pair below a kill
//   9, 10  a second refresh; the older pair after the newer
//   11     two requests at one time: every holder ends on the same one
//   12     a request from the far future
//   14     a tenth field, a field at the wrong length
//   15     first receipt keeps the pair, counts its bytes, passes it on
//   16     the hold bound leaves a merge commit with the entry
//   17     a holder that caches four fields (4.177.1): three scenes
//   18     the switch off
//
// Run: node test/fence_refresh_request.mjs
// =====================================================================
import { splitScene, idHex, author } from './lib/mergeFixture.mjs';
import { buildEnvelope } from '../src/pubsub/envelope.js';
import { buildRefresh, verifyRefresh, shapeRefresh, refreshLater, refreshBytes, wireEntryOf, REFRESH_KIND } from '../src/pubsub/refresh.js';
import { verifyKill } from '../src/pubsub/kill.js';
import { createAuthorIdentity } from '../src/identity/index.js';
import { FUTURE_TOLERANCE_MS } from '../src/pubsub/constants.js';

let passed = 0, failed = 0;
const check = (label, ok, x = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + x}`); ok ? passed++ : failed++; };
const entry = (role, id) => role.cache.filter((c) => c.msgId === id);
const ON = { republishRefresh: true };

console.log('fence_refresh_request: a later copy is a refresh only with the author\'s signed request');

// One envelope of body {k} on the scene's topic, and a request for it.
const envOf = (S, k, ts) => buildEnvelope({ topic: S.Lt.desc, message: { k }, seq: k, identity: author, ts });
const reqOf = (S, env, ts, extra = {}) => buildRefresh({ topicId: idHex(S.Lt.topicId), msgId: env.msgId, pubTs: env.ts, pubSeq: env.seq, ts, identity: author, ...extra });
const pub = async (S, node, env, req) => { await node.handlers.get('pubsub:pub')({ topicId: idHex(S.Lt.topicId), json: JSON.stringify(env), ...(req ? { refreshReq: req } : {}) }, S.meta(node)); await S.fab.settle(); };
// Count what W shows for one id from here on.
const watch = (node, id) => {
  const seen = { fanout: 0, app: 0, msgs: [] };
  const f0 = node.am._fanout.bind(node.am), d0 = node.am._deliverToApp.bind(node.am);
  node.am._fanout = (role, msg, ...r) => { if (msg?.msgId === id) { seen.fanout++; seen.msgs.push(msg); } return f0(role, msg, ...r); };
  node.am._deliverToApp = (t, json, mid, ...r) => { if (mid === id) seen.app++; return d0(t, json, mid, ...r); };
  return seen;
};

{ // THE OBJECT
  console.log('\n— the request');
  const S = await splitScene('refreq-object', { wOpts: ON, lOpts: ON });
  const env = await envOf(S, 7, S.fab.clock);
  const q = await reqOf(S, env, S.fab.clock + 1);
  check('a built request has the nine fields and verifies', Object.keys(q).length === 9 && q.kind === REFRESH_KIND && (await verifyRefresh(q)).ok === true);
  check('it names the exact publication: msgId, pubTs, pubSeq', q.msgId === env.msgId && q.pubTs === env.ts && q.pubSeq === env.seq);
  for (const [f, v] of [['pubTs', q.pubTs + 1], ['pubSeq', q.pubSeq + 1], ['ts', q.ts + 1], ['opId', 'a'.repeat(32)], ['msgId', 'b'.repeat(64)], ['topicId', 'c'.repeat(66)]]) {
    const r = await verifyRefresh({ ...q, [f]: v });
    check(`changing ${f} breaks the signature`, r.ok === false && r.reason === 'bad_signature', JSON.stringify(r));
  }
  check('a TENTH field is no request', shapeRefresh({ ...q, extra: 1 }) === null && (await verifyRefresh({ ...q, extra: 1 })).reason === 'bad_shape');
  check('a field at the wrong length is no request', shapeRefresh({ ...q, opId: q.opId + '0' }) === null && shapeRefresh({ ...q, msgId: q.msgId.slice(1) }) === null);
  check('an upper-case hex digit is no request', shapeRefresh({ ...q, opId: q.opId.toUpperCase().replace(/[0-9]/g, 'A') }) === null);
  check('a missing field is no request', (() => { const { ts, ...rest } = q; return shapeRefresh(rest) === null; })());
  check('a refresh signature is not a kill signature', (await verifyKill({ kind: 'axona:pubsub-kill:v1', topicId: q.topicId, msgId: q.msgId, ts: q.ts, seq: q.pubSeq, signerPubkey: q.signerPubkey, signature: q.signature })).ok === false);
  check('later is by ts', refreshLater({ ts: 5, opId: 'f' }, { ts: 6, opId: '0' }) === true && refreshLater({ ts: 6, opId: '0' }, { ts: 5, opId: 'f' }) === false);
  check('and at one ts by opId; the same request is not later than itself', refreshLater({ ts: 5, opId: 'a' }, { ts: 5, opId: 'b' }) === true && refreshLater({ ts: 5, opId: 'b' }, { ts: 5, opId: 'a' }) === false && refreshLater({ ts: 5, opId: 'a' }, { ts: 5, opId: 'a' }) === false);
  check('any request is later than none', refreshLater(null, q) === true && refreshLater(q, null) === false);
  check('an entry with no request and no hold bound is the four fields it always was', JSON.stringify(Object.keys(wireEntryOf({ json: 'j', publishTs: 1, msgId: 'm', seq: 2, bytes: 9 }))) === '["json","publishTs","msgId","seq"]');
}

{ // 15, 9, 10 — at ONE root
  console.log('\n— one root: first receipt, a second refresh, the older pair after it');
  const S = await splitScene('refreq-root', { wOpts: ON, lOpts: ON });
  const W = S.W, role = S.wRole;
  // 15: FIRST RECEIPT with a pair. An ordinary first acceptance; the entry keeps the request.
  const e1 = await envOf(S, 9, S.fab.clock += 10), q1 = await reqOf(S, e1, S.fab.clock);
  const x = e1.msgId, seen = watch(W, x);
  await pub(S, W, e1, q1);
  const h1 = entry(role, x)[0];
  check('15 a first receipt with a pair is cached once and KEEPS the request', entry(role, x).length === 1 && h1.req?.opId === q1.opId && h1.req.signature === q1.signature, JSON.stringify(h1?.req));
  check('15 the entry\'s byte count includes the request', h1.bytes === h1.json.length + 80 + refreshBytes(q1) && role.cacheBytes === role.cache.reduce((t, c) => t + c.bytes, 0), JSON.stringify({ bytes: h1.bytes, json: h1.json.length, req: refreshBytes(q1) }));
  check('15 it is passed down ONCE, the request with it', seen.fanout === 1 && seen.app === 1 && seen.msgs[0].req?.opId === q1.opId, JSON.stringify({ fanout: seen.fanout, app: seen.app }));
  await pub(S, W, e1, q1);
  check('15 a retry of that pair is a duplicate at once', entry(role, x).length === 1 && entry(role, x)[0].publishTs === h1.publishTs && seen.fanout === 1);
  // a plain later-signed copy: a retry
  const eRetry = await envOf(S, 9, S.fab.clock += 10);
  await pub(S, W, eRetry, null);
  check('a LATER-SIGNED copy with no request is a duplicate', entry(role, x)[0].publishTs === h1.publishTs && entry(role, x)[0].json === h1.json && seen.fanout === 1);
  // 9: a second refresh
  const e2 = await envOf(S, 9, S.fab.clock += 10), q2 = await reqOf(S, e2, S.fab.clock);
  await pub(S, W, e2, q2);
  const h2 = entry(role, x)[0];
  check('9 a second pub(refresh) is a second refresh: a new opId, a later ts', q2.opId !== q1.opId && q2.ts > q1.ts);
  check('9 the hold moved again: one entry, a later stamp, the new request kept', entry(role, x).length === 1 && h2.publishTs > h1.publishTs && h2.req.opId === q2.opId && h2.json === JSON.stringify(e2), JSON.stringify({ n: entry(role, x).length }));
  check('9 passed down once more', seen.fanout === 2 && seen.app === 2, JSON.stringify(seen.fanout));
  // 10: the older pair after the newer
  await pub(S, W, e1, q1);
  check('10 the OLDER pair after the newer one is a duplicate', entry(role, x).length === 1 && entry(role, x)[0].publishTs === h2.publishTs && entry(role, x)[0].req.opId === q2.opId && seen.fanout === 2);
  // 5: a request that names ANOTHER envelope of the same msgId
  const e3 = await envOf(S, 9, S.fab.clock += 10);
  const qWrongTs = await buildRefresh({ topicId: idHex(S.Lt.topicId), msgId: e3.msgId, pubTs: e2.ts, pubSeq: e2.seq, ts: S.fab.clock, identity: author });
  await pub(S, W, e3, qWrongTs);
  check('5 a request whose pubTs names a different envelope of the id is a duplicate', entry(role, x)[0].publishTs === h2.publishTs && entry(role, x)[0].req.opId === q2.opId && seen.fanout === 2);
  const qWrongSeq = await buildRefresh({ topicId: idHex(S.Lt.topicId), msgId: e3.msgId, pubTs: e3.ts, pubSeq: e3.seq + 1, ts: S.fab.clock, identity: author });
  await pub(S, W, e3, qWrongSeq);
  check('5 and so is one whose pubSeq does', entry(role, x)[0].publishTs === h2.publishTs && seen.fanout === 2);
  // 6: another key
  const other = await createAuthorIdentity();
  const qOther = await buildRefresh({ topicId: idHex(S.Lt.topicId), msgId: e3.msgId, pubTs: e3.ts, pubSeq: e3.seq, ts: S.fab.clock, identity: other });
  check('6 the other key\'s request is well formed and verifies as ITS OWN', (await verifyRefresh(qOther)).ok === true && qOther.signerPubkey !== author.pubkeyHex);
  await pub(S, W, e3, qOther);
  check('6 a request signed by ANOTHER key over the author\'s envelope is a duplicate', entry(role, x)[0].publishTs === h2.publishTs && entry(role, x)[0].req.opId === q2.opId && seen.fanout === 2);
  // another topic's request
  const qOtherTopic = await buildRefresh({ topicId: idHex(S.Lt.topicId ^ 1n), msgId: e3.msgId, pubTs: e3.ts, pubSeq: e3.seq, ts: S.fab.clock, identity: author });
  await pub(S, W, e3, qOtherTopic);
  check('a request for ANOTHER topic is a duplicate here', entry(role, x)[0].publishTs === h2.publishTs && seen.fanout === 2);
  // 12: the far future
  const qFuture = await reqOf(S, e3, S.fab.clock + FUTURE_TOLERANCE_MS + 60_000);
  await pub(S, W, e3, qFuture);
  check('12 a request more than the tolerance ahead is a duplicate', entry(role, x)[0].publishTs === h2.publishTs && entry(role, x)[0].req.opId === q2.opId && seen.fanout === 2);
  const q3 = await reqOf(S, e3, S.fab.clock += 10);
  await pub(S, W, e3, q3);
  check('12 and a later VALID request still lands: nothing was blocked', entry(role, x)[0].req.opId === q3.opId && entry(role, x)[0].publishTs > h2.publishTs && seen.fanout === 3);
  // 14: a tenth field, a wrong length
  const e4 = await envOf(S, 9, S.fab.clock += 10), q4 = await reqOf(S, e4, S.fab.clock);
  const stampBefore = entry(role, x)[0].publishTs;
  await pub(S, W, e4, { ...q4, extra: 'x' });
  await pub(S, W, e4, { ...q4, opId: q4.opId.slice(1) });
  check('14 a request with a tenth field, or a field at the wrong length, refreshes nothing', entry(role, x)[0].publishTs === stampBefore && entry(role, x)[0].req.opId === q3.opId && seen.fanout === 3);
  const e5 = await envOf(S, 21, S.fab.clock += 10), q5 = await reqOf(S, e5, S.fab.clock);
  await pub(S, W, e5, { ...q5, extra: 'x' });
  check('14 on a first receipt it is cached as a plain message: nothing of it stored', entry(role, e5.msgId).length === 1 && !('req' in entry(role, e5.msgId)[0]));
  // 8: below a kill
  const e6 = await envOf(S, 31, S.fab.clock += 10);
  await pub(S, W, e6, null);
  check('8 (setup) the message is held', entry(role, e6.msgId).length === 1);
  await S.kill(W, e6.msgId, 31_000_000);
  check('8 (setup) the kill removed it', entry(role, e6.msgId).length === 0 && role.tombstones.has(e6.msgId));
  const q6 = await reqOf(S, e6, S.fab.clock += 10);
  const seenK = watch(W, e6.msgId);
  await pub(S, W, e6, q6);
  check('8 a pair for the killed publication stays deleted: not cached, not shown, the tombstone stands', entry(role, e6.msgId).length === 0 && role.tombstones.has(e6.msgId) && seenK.fanout === 0 && seenK.app === 0, JSON.stringify(seenK));
}

// 11 — two requests at ONE time: every holder ends on the same one, in either arrival order
for (const order of ['lo-hi', 'hi-lo']) {
  const S = await splitScene('refreq-tie-' + order, { wOpts: ON, lOpts: ON });
  const e0 = await envOf(S, 7, S.fab.clock += 10); await pub(S, S.W, e0, null);
  const eA = await envOf(S, 7, S.fab.clock += 10), eB = await envOf(S, 7, S.fab.clock += 10);
  const at = S.fab.clock + 1;
  const qA = await reqOf(S, eA, at, { opId: '1'.repeat(32) }), qB = await reqOf(S, eB, at, { opId: 'e'.repeat(32) });
  const seen = watch(S.W, e0.msgId);
  if (order === 'lo-hi') { await pub(S, S.W, eA, qA); await pub(S, S.W, eB, qB); } else { await pub(S, S.W, eB, qB); await pub(S, S.W, eA, qA); }
  const h = entry(S.wRole, e0.msgId);
  check(`11 ${order}: one entry, at the request with the GREATER opId`, h.length === 1 && h[0].req.opId === qB.opId && h[0].json === JSON.stringify(eB), JSON.stringify(h[0]?.req?.opId));
  check(`11 ${order}: shown ${order === 'lo-hi' ? 'twice (each was later when it came)' : 'once (the lesser came second: a duplicate)'}`, seen.fanout === (order === 'lo-hi' ? 2 : 1), String(seen.fanout));
}

{ // 3, 4 — the same pair at BOTH roots, the merge, the pair again
  console.log('\n— two roots: the same pair at both');
  const S = await splitScene('refreq-both', { wOpts: ON, lOpts: ON });
  await S.stamp(S.W, 1);
  const x = await S.stamp(S.W, 7); await S.stamp(S.Ln, 7);
  const e = await envOf(S, 7, S.fab.clock += 10), q = await reqOf(S, e, S.fab.clock);
  const seen = watch(S.W, x);
  await pub(S, S.W, e, q); await pub(S, S.Ln, e, q);
  await S.stamp(S.Ln, 2);
  const w0 = entry(S.wRole, x)[0], l0 = entry(S.lRole, x)[0];
  check('3 (setup) both roots took the pair once', seen.fanout === 1 && w0.req.opId === q.opId && l0.req.opId === q.opId);
  await S.trigger();
  const acked = S.logs(S.W, 'merge-acked')[0]?.ctx, h = entry(S.wRole, x);
  check('3 the round acks full and completes', !!acked && acked.full === true && S.logs(S.W, 'merge-complete').length === 1 && S.lRole.isRoot === false, JSON.stringify(acked));
  check('3 ONE entry at W, at W\'s own stamp for it: nothing adopted', h.length === 1 && h[0].publishTs === w0.publishTs && h[0].seq === w0.seq && h[0].req.opId === q.opId, JSON.stringify({ n: h.length, ts: h[0]?.publishTs, was: w0.publishTs }));
  check('3 ONE delivery beyond the first, ONE hold extension: the merge showed nothing', seen.fanout === 1 && seen.app === 1, JSON.stringify({ fanout: seen.fanout, app: seen.app }));
  check('3 no hold bound was invented for it', !Number.isFinite(h[0].holdTs));
  // 4: the same pair again, after the merge
  await pub(S, S.W, e, q);
  const h4 = entry(S.wRole, x);
  check('4 the same pair again after the merge is a duplicate: stamp and bound unchanged', h4.length === 1 && h4[0].publishTs === w0.publishTs && !Number.isFinite(h4[0].holdTs) && seen.fanout === 1, JSON.stringify({ ts: h4[0]?.publishTs }));
}

{ // 2, 16, 15 (relay), 17 — L took a named refresh; the merge; what leaves W afterwards
  console.log('\n— two roots: a named refresh at L, and what leaves W after the merge');
  const S = await splitScene('refreq-hold', { wOpts: ON, lOpts: ON });
  await S.stamp(S.W, 1);
  const x = await S.stamp(S.W, 7); await S.stamp(S.Ln, 7, 0, { refresh: true }); const lq = S.stamp.last.req;
  await S.stamp(S.Ln, 2);
  const l0 = entry(S.lRole, x)[0];
  await S.trigger();
  const h = entry(S.wRole, x);
  check('2 W holds L\'s copy once, with the REQUEST kept and L\'s hold bound', h.length === 1 && h[0].json === l0.json && h[0].req?.opId === lq.opId && h[0].holdTs === l0.publishTs && h[0].publishTs > l0.publishTs, JSON.stringify({ n: h.length, holdTs: h[0]?.holdTs, lTs: l0.publishTs }));
  // 16: the entry W sends from now on carries both
  const we = wireEntryOf(h[0]);
  check('16 the entry W sends carries the request and the hold bound', we.req?.opId === lq.opId && we.holdTs === l0.publishTs);
  const sent = []; const r0 = S.W.am._route.bind(S.W.am); S.W.am._route = (to, type, payload) => { sent.push({ type, payload }); return r0(to, type, payload); };
  S.W.am._replayTo(S.wRole, idHex(S.lId), 0, false); await S.fab.settle();
  S.W.am._route = r0;
  const replayed = sent.filter((f) => f.type === 'pubsub:deliver').flatMap((f) => f.payload.msgs || []).find((m) => m.msgId === x);
  check('16 a REPLAY from W carries them to a reader', !!replayed && replayed.req?.opId === lq.opId && replayed.holdTs === l0.publishTs, JSON.stringify(replayed && { req: !!replayed.req, holdTs: replayed.holdTs }));
  const snap = S.W.am._syncSnapshot(S.wRole).msgs.find((m) => m.msgId === x);
  check('16 and a SYNC snapshot does', !!snap && snap.req?.opId === lq.opId && snap.holdTs === l0.publishTs);
  // 16: the receiver's cut. A bound above the stamp is cut to the stamp; a bound below it is kept.
  { const R2 = await splitScene('refreq-hold-rx', { wOpts: ON, lOpts: ON });
    const eA = await envOf(R2, 41, R2.fab.clock += 10), eB = await envOf(R2, 42, R2.fab.clock += 10);
    const ts = R2.fab.clock;
    const ra = await R2.W.am._ingestStamped(R2.wRole, { json: JSON.stringify(eA), msgId: eA.msgId, publishTs: ts, seq: 1, holdTs: ts + 5_000_000 });
    const rb = await R2.W.am._ingestStamped(R2.wRole, { json: JSON.stringify(eB), msgId: eB.msgId, publishTs: ts + 1, seq: 2, holdTs: ts - 9000 });
    check('16 a hold bound ABOVE the stamp is cut to the stamp: it never lengthens a hold', ra === 'held' && entry(R2.wRole, eA.msgId)[0].holdTs === ts, JSON.stringify(entry(R2.wRole, eA.msgId)[0]?.holdTs));
    check('16 a hold bound below the stamp is kept, and the role now ages by it', rb === 'held' && entry(R2.wRole, eB.msgId)[0].holdTs === ts - 9000 && R2.wRole.holdBound === true); }

  // 15 at a child of W: FIRST RECEIPT on the DELIVER path (L is now W's child). 17 is the same scene with L on four fields.
  const e9 = await envOf(S, 9, S.fab.clock += 10), q9 = await reqOf(S, e9, S.fab.clock);
  const seenL = watch(S.Ln, e9.msgId);
  await pub(S, S.W, e9, q9);
  const l9 = entry(S.lRole, e9.msgId);
  check('15 a child that first receives a pair on DELIVER caches it once and keeps the request it checked', l9.length === 1 && l9[0].req?.opId === q9.opId && l9[0].bytes === l9[0].json.length + 80 + refreshBytes(q9), JSON.stringify({ n: l9.length, req: l9[0]?.req?.opId?.slice(0, 6) }));
  check('15 and passes it on with the request', seenL.fanout === 1 && seenL.msgs[0].req?.opId === q9.opId, String(seenL.fanout));
  // a refresh of an id the child holds: its own check, then replaced
  const e9b = await envOf(S, 9, S.fab.clock += 10), q9b = await reqOf(S, e9b, S.fab.clock);
  await pub(S, S.W, e9b, q9b);
  const l9b = entry(S.lRole, e9.msgId);
  check('a refresh of an id the child HOLDS replaces its copy on its own check, and is passed on', l9b.length === 1 && l9b[0].req.opId === q9b.opId && l9b[0].json === JSON.stringify(e9b) && seenL.fanout === 2, JSON.stringify({ n: l9b.length, fan: seenL.fanout }));
  // a forged request on DELIVER is dropped, the body still cached as plain
  { const e10 = await envOf(S, 10, S.fab.clock += 10), q10 = await reqOf(S, e10, S.fab.clock);
    const bad = { ...q10, signature: q10.signature.slice(0, -2) + (q10.signature.endsWith('00') ? '11' : '00') };
    await S.Ln.handlers.get('pubsub:deliver')({ topicId: idHex(S.Lt.topicId), from: idHex(S.wId), msgs: [{ json: JSON.stringify(e10), msgId: e10.msgId, publishTs: S.fab.clock, seq: 900, req: bad }] }, { targetId: S.lId, isTerminal: true, hopCount: 1, fromId: idHex(S.wId) });
    await S.fab.settle();
    const l10 = entry(S.lRole, e10.msgId);
    check('a request that does not verify is NOT kept: the body is cached as a plain message', l10.length === 1 && !('req' in l10[0]), JSON.stringify(l10[0] && Object.keys(l10[0]))); }
}

{ // 17 — a holder that caches FOUR FIELDS (a 4.177.1 node is this branch with the switch off, on these three paths)
  console.log('\n— below a holder that caches four fields (17)');
  const S = await splitScene('refreq-old', { wOpts: ON, lOpts: { republishRefresh: false } });
  await S.stamp(S.W, 1); await S.stamp(S.Ln, 2);
  await S.trigger();
  check('17 (setup) the merge completed; L is W\'s child and has the switch off', S.logs(S.W, 'merge-complete').length === 1 && S.lRole.isRoot === false && S.Ln.am._republishRefresh === false);
  // live first arrival
  const e9 = await envOf(S, 9, S.fab.clock += 10), q9 = await reqOf(S, e9, S.fab.clock);
  const seenL = watch(S.Ln, e9.msgId);
  await pub(S, S.W, e9, q9);
  const l9 = entry(S.lRole, e9.msgId);
  check('17 LIVE FIRST ARRIVAL: the old holder caches four fields, no request', l9.length === 1 && !('req' in l9[0]) && l9[0].bytes === l9[0].json.length + 80, JSON.stringify(l9[0] && Object.keys(l9[0])));
  check('17 and its live fan-out passes the ORIGINAL entry down, request included', seenL.fanout === 1 && seenL.msgs[0].req?.opId === q9.opId, JSON.stringify({ fan: seenL.fanout, req: !!seenL.msgs[0]?.req }));
  // held duplicate
  const e9b = await envOf(S, 9, S.fab.clock += 10), q9b = await reqOf(S, e9b, S.fab.clock);
  await pub(S, S.W, e9b, q9b);
  check('17 HELD DUPLICATE: a refresh of an id it holds stops at the old holder: nothing replaced, nothing sent on', entry(S.lRole, e9.msgId).length === 1 && entry(S.lRole, e9.msgId)[0].json === JSON.stringify(e9) && seenL.fanout === 1, String(seenL.fanout));
  check('17 while the updated root above it did refresh', entry(S.wRole, e9.msgId)[0].req.opId === q9b.opId);
  // replay
  const sent = []; const r0 = S.Ln.am._route.bind(S.Ln.am); S.Ln.am._route = (to, type, payload) => { sent.push({ type, payload }); return true; };
  S.Ln.am._replayTo(S.lRole, idHex(S.wId), 0, false); S.Ln.am._route = r0;
  const rp = sent.filter((f) => f.type === 'pubsub:deliver').flatMap((f) => f.payload.msgs || []).find((m) => m.msgId === e9.msgId);
  check('17 REPLAY: what the old holder sends later is rebuilt from four fields: the older envelope, no request', !!rp && !('req' in rp) && rp.json === JSON.stringify(e9), JSON.stringify(rp && Object.keys(rp)));
  // the UPDATED holder beside it
  const before = entry(S.wRole, e9.msgId)[0];
  const r1 = await S.W.am._ingestStamped(S.wRole, { json: rp.json, msgId: rp.msgId, publishTs: before.publishTs + 5000, seq: before.seq + 5 });
  check('17 an updated holder does not lose the request it took when the old peer sends the OLDER envelope', r1 === 'held' && entry(S.wRole, e9.msgId)[0] === before && before.req.opId === q9b.opId, String(r1));
  check('17 the old peer\'s request-less copy counts as covered (a duplicate), and a later REQUEST does not', S.W.am._bodyCovers(S.wRole, { json: rp.json, msgId: rp.msgId, publishTs: before.publishTs + 5000 }) === true
    && S.W.am._bodyCovers(S.wRole, { json: JSON.stringify(e9b), msgId: rp.msgId, publishTs: before.publishTs + 5000, req: await reqOf(S, e9b, q9b.ts + 5) }) === false);
  // an updated holder that has only the PLAIN older copy: the old peer's request-less NEWER envelope is a duplicate; the pair still lands
  { const S2 = await splitScene('refreq-old-2', { wOpts: ON, lOpts: ON });
    const p0 = await envOf(S2, 7, S2.fab.clock += 10); await pub(S2, S2.W, p0, null);
    const h0 = entry(S2.wRole, p0.msgId)[0];
    const p1 = await envOf(S2, 7, S2.fab.clock += 10), q1 = await reqOf(S2, p1, S2.fab.clock);
    const ra = await S2.W.am._ingestStamped(S2.wRole, { json: JSON.stringify(p1), msgId: p1.msgId, publishTs: h0.publishTs + 100, seq: h0.seq + 1 });
    check('17 the NEWER envelope with no request (from an old peer) is a duplicate at an updated holder', ra === 'held' && entry(S2.wRole, p0.msgId)[0] === h0);
    S2.wRole.isRoot = false;   // a holder that is not the root takes a stamped pair on its own check
    const rb = await S2.W.am._ingestStamped(S2.wRole, { json: JSON.stringify(p1), msgId: p1.msgId, publishTs: h0.publishTs + 200, seq: h0.seq + 2, req: q1 });
    const h1 = entry(S2.wRole, p0.msgId);
    check('7/17 and the PAIR, when it comes, is still taken: the request-less copy covered nothing', rb === 'held' && h1.length === 1 && h1[0].req?.opId === q1.opId && h1[0].publishTs === h0.publishTs + 200, JSON.stringify({ rb, n: h1.length })); }
}

{ // 18 — THE SWITCH OFF
  console.log('\n— the switch off (18)');
  const S = await splitScene('refreq-off', { wOpts: { republishRefresh: false }, lOpts: { republishRefresh: false } });
  const e1 = await envOf(S, 9, S.fab.clock += 10), q1 = await reqOf(S, e1, S.fab.clock);
  const seen = watch(S.W, e1.msgId);
  await pub(S, S.W, e1, q1);
  const h1 = entry(S.wRole, e1.msgId)[0];
  check('18 a first receipt with a pair is cached as a plain message: nothing stored', entry(S.wRole, e1.msgId).length === 1 && !('req' in h1) && h1.bytes === h1.json.length + 80);
  check('18 and nothing of the request rides out', seen.fanout === 1 && !('req' in seen.msgs[0]) && JSON.stringify(Object.keys(seen.msgs[0])) === '["json","publishTs","msgId","seq"]', JSON.stringify(Object.keys(seen.msgs[0] || {})));
  const e2 = await envOf(S, 9, S.fab.clock += 10), q2 = await reqOf(S, e2, S.fab.clock);
  await pub(S, S.W, e2, q2);
  check('18 a pair for a HELD id is a plain repeat: one entry, the first stamp, shown once', entry(S.wRole, e1.msgId).length === 1 && entry(S.wRole, e1.msgId)[0] === h1 && seen.fanout === 1);
  const r = await S.W.am._ingestStamped(S.wRole, { json: JSON.stringify(e2), msgId: e2.msgId, publishTs: h1.publishTs + 5000, seq: h1.seq + 5, req: q2, holdTs: h1.publishTs - 5000 });
  check('18 a stamped pair is held, not taken; a hold bound is not read', r === 'held' && entry(S.wRole, e1.msgId)[0] === h1 && !('holdTs' in h1));
  check('18 any held copy covers a push, request or not', S.W.am._bodyCovers(S.wRole, { json: JSON.stringify(e2), msgId: e2.msgId, publishTs: h1.publishTs + 5000, req: q2 }) === true);
  check('18 the publisher\'s side sends no request either', (() => { const out = []; const s0 = S.W.am._send.bind(S.W.am); S.W.am._send = (type, payload) => { out.push(payload); }; S.W.am.pubsubPublish(S.Lt.topicId, JSON.stringify(e2), { postHash: e2.msgId, refreshReq: q2 }); S.W.am._send = s0; return out.length >= 1 && !('refreshReq' in out[0]); })());
}

console.log(`\nfence_refresh_request: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
