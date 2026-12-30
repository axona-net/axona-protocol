#!/usr/bin/env node
// =====================================================================
// fence_reader_catch_up.mjs — a reader that changes roots catches up by
// itself (axona-docs architecture/Republish-Extends-The-Hold-v0.10; David
// 2026-12-30 "Keep the API simple"; Aster 4a9615f7, 836fffb8, 9b66ab2e;
// Orion da87926a).
//
// A reader keeps one number per topic: the highest root stamp it has seen.
// It is one root's clock. After a merge the reader is under W with a
// number L gave it; what W stamped BELOW that number is never asked for.
//
// THE SCENE. Two roots. W stamps 1 and 3 first (the lower stamps). L stamps
// 2 later (a higher stamp). A pure reader R reads L from zero: it has 2,
// and its number is L's stamp of 2. R goes away. The roots merge. L goes
// away. R comes back and subscribes: it lands on W with L's number. W
// holds 1 and 3 below it.
//
// The application's callback is the only thing R's "application" has. No
// call is made on R's behalf beyond subscribe. The numbers are the note's.
//
// Run: node test/fence_reader_catch_up.mjs
// =====================================================================
import { splitScene, freshId, idHex, author } from './lib/mergeFixture.mjs';
import { buildEnvelope } from '../src/pubsub/envelope.js';
import { CATCHUP_WAIT_MS, CATCHUP_MAX_ATTEMPTS, CATCHUP_MAX_DEFERS, CATCHUP_RETRY_MS, CATCHUP_HINT_MIN_MS, SNAP_WINDOW_MS } from '../src/pubsub/constants.js';

let passed = 0, failed = 0;
const check = (label, ok, x = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + x}`); ok ? passed++ : failed++; };
const TL = { topicLifetime: true, catchUpDelayMs: [0, 0] };
// A reader FARTHER from the topic than both roots: a closer one is the topic's
// own terminal and takes a root of its own, which is another scene.
const farId = async (S) => { for (;;) { const id = await freshId(); if ((id ^ S.Lt.topicId) > (S.lId ^ S.Lt.topicId) && (id ^ S.Lt.topicId) > (S.wId ^ S.Lt.topicId)) return id; } };

console.log('fence_reader_catch_up: a reader that changes roots catches up by itself');

// Build the scene up to "R is back, on W, with L's number". Returns the handles.
async function scene(name, { wExtra = {}, rExtra = {}, kill = false } = {}) {
  const S = await splitScene(name, { wOpts: { ...TL, ...wExtra }, lOpts: { ...TL } });
  const topic = S.Lt.topicId, tHex = idHex(topic);
  const x1 = await S.stamp(S.W, 1), x3 = await S.stamp(S.W, 3);
  const x2 = await S.stamp(S.Ln, 2);
  const R = S.fab.addNode(await farId(S), { ...TL, ...rExtra });
  const rows = []; const dels = [];
  const shapes = new Set();
  // The ONE callback an application has. A deletion comes through it as a row whose body says { deleted: true }.
  R.am.onPubsubDelivery((t, json, msgId, publishTs) => { let o = null; try { o = JSON.parse(json); } catch { /* an opaque body */ } if (o && o.deleted === true) { dels.push(msgId); shapes.add('deletion'); } else { rows.push({ msgId, publishTs }); shapes.add(o && typeof o.msgId === 'string' && typeof o.signature === 'string' ? 'message' : 'other:' + Object.keys(o || {}).join(',')); } });
  // R reads L, from zero
  R.am._upstream.set(topic, [idHex(S.lId)]);
  R.am._lastSeenTsByTopic.set(topic, 0);
  R.am.pubsubSubscribe(topic); await S.fab.settle();
  const numberAtL = R.am._lastSeenTsByTopic.get(topic);
  // R goes away; the roots merge; (a deletion at W while R is away); L goes away
  R.alive = false;
  await S.trigger();
  let killed = null;
  if (kill) { killed = x2; await S.kill(S.W, x2, 2_000_000); }
  S.Ln.alive = false;
  // R comes back and subscribes: it lands on W
  R.alive = true;
  R.am._upstream.delete(topic);
  await R.am._sendSubscribe(topic); await S.fab.settle();
  const of = (id) => rows.filter((r) => r.msgId === id).length;
  const tick = async (ms = 0) => { S.fab.clock += ms; R.am._catchUpTick(S.fab.clock); await S.fab.settle(); };
  return { S, R, topic, tHex, x1, x2, x3, rows, dels, numberAtL, of, tick, killed, shapes };
}

{ // 1, 2, 8, 11, 15 — the fault, and the catch-up
  console.log('\n— back under W with L\'s number');
  const { S, R, topic, x1, x2, x3, rows, numberAtL, of, tick, shapes } = await scene('reader-catch-up-1');
  const wHas = (id) => S.wRole.cache.find((c) => c.msgId === id);
  check('(setup) R read 2 from L; its number is L\'s stamp of 2, ABOVE W\'s stamps of 1 and 3', of(x2) === 1 && numberAtL > 0 && wHas(x1).publishTs < numberAtL && wHas(x3).publishTs < numberAtL, JSON.stringify({ numberAtL, w1: wHas(x1)?.publishTs, w3: wHas(x3)?.publishTs }));
  check('(setup) the merge completed; W holds 1, 2 and 3; R has no role (a pure reader)', S.logs(S.W, 'merge-complete').length === 1 && [x1, x2, x3].every((id) => !!wHas(id)) && !R.am.axonRoles.has(topic));
  const cu = R.am._catchUp.get(topic);
  check('1 the change of root OPENED a catch-up, on an EMPTY reply: W had nothing above R\'s number to send', !!cu && cu.transition === 1 && cu.frozen === numberAtL && of(x1) === 0 && of(x3) === 0, JSON.stringify({ cu: cu && { t: cu.transition, f: cu.frozen, s: cu.state }, n1: of(x1), n3: of(x3) }));
  check('the number is FROZEN while it is open', R.am._lastSeenTsByTopic.get(topic) === numberAtL);
  await tick();
  check('1/2 with no call from the application R is delivered 1 and 3, once each', of(x1) === 1 && of(x3) === 1, JSON.stringify({ n1: of(x1), n3: of(x3) }));
  check('8 and 2 is NOT delivered again', of(x2) === 1, String(of(x2)));
  check('18 the catch-up is closed; started and completed each moved ONCE, failed did not', !R.am._catchUp.has(topic) && R.am._catchUpStats.started === 1 && R.am._catchUpStats.completed === 1 && R.am._catchUpStats.failed === 0, JSON.stringify(R.am._catchUpStats));
  const hw = Math.max(...S.wRole.cache.map((c) => c.publishTs));
  check('the number moved to W\'s high water', R.am._lastSeenTsByTopic.get(topic) === hw, JSON.stringify({ n: R.am._lastSeenTsByTopic.get(topic), hw }));
  check('15 the application saw only message rows: three, and no other shape', rows.length === 3 && shapes.size === 1 && shapes.has('message'), JSON.stringify({ n: rows.length, shapes: [...shapes] }));
  // a renewal after it: nothing again, and the number holds
  await R.am._sendSubscribe(topic); await S.fab.settle();
  check('8 a renewal afterwards delivers nothing again', rows.length === 3 && !R.am._catchUp.has(topic));
  // 12: an epoch change under the SAME root opens nothing
  S.wRole.epoch = (S.wRole.epoch | 0) + 1;
  await R.am._sendSubscribe(topic); await S.fab.settle();
  check('12 an epoch change under the SAME root opens no catch-up', !R.am._catchUp.has(topic) && R.am._catchUpStats.started === 1);
}

{ // 8 (lower clock) — the new root's clock is BEHIND the reader's number
  console.log('\n— a new root whose clock is lower');
  const { S, R, topic, numberAtL, tick } = await scene('reader-catch-up-lower');
  const hw = Math.max(...S.wRole.cache.map((c) => c.publishTs));
  // push R's number far above anything W holds, as a root with a fast clock would have left it
  R.am._catchUp.get(topic).frozen = hw + 5_000_000; R.am._lastSeenTsByTopic.set(topic, hw + 5_000_000);
  R.am.mySubscriptions.get(topic).since = hw + 5_000_000;
  await tick();
  check('8 on completion the number moves DOWN to the new root\'s high water', R.am._lastSeenTsByTopic.get(topic) === hw && R.am._sinceFor(topic) === hw, JSON.stringify({ n: R.am._lastSeenTsByTopic.get(topic), since: R.am._sinceFor(topic), hw, was: numberAtL }));
}

{ // 5 — a deletion made at W while the reader was away
  console.log('\n— a deletion while the reader was away');
  const { R, topic, x1, x2, x3, dels, of, tick, shapes } = await scene('reader-catch-up-del', { kill: true });
  await tick();
  check('5 the deletion of 2 is delivered ONCE, as a deletion; 1 and 3 as rows', dels.filter((d) => d === x2).length === 1 && of(x1) === 1 && of(x3) === 1 && !R.am._catchUp.has(topic), JSON.stringify({ dels: dels.length, n1: of(x1), n3: of(x3) }));
  check('and the deleted message is not delivered again as a message', of(x2) === 1, String(of(x2)));
  check('15 only message rows and deletion rows reached the application', shapes.size === 2 && shapes.has('message') && shapes.has('deletion'), JSON.stringify([...shapes]));
}

{ // 3, 4, 6 — a lost part, parts out of order and twice, an unnumbered empty reply
  console.log('\n— parts lost, repeated, out of order');
  // large bodies so the snapshot is several frames
  const S = await splitScene('reader-catch-up-parts', { wOpts: { ...TL }, lOpts: { ...TL } });
  const topic = S.Lt.topicId;
  const ids = [];
  for (const k of [1, 3, 5, 7, 9, 11]) ids.push(await S.stamp(S.W, k, 13_000));
  const x2 = await S.stamp(S.Ln, 2);
  const R = S.fab.addNode(await farId(S), { ...TL });
  const rows = []; R.am.onPubsubDelivery((t, json, msgId) => rows.push(msgId));
  R.am._upstream.set(topic, [idHex(S.lId)]); R.am._lastSeenTsByTopic.set(topic, 0);
  R.am.pubsubSubscribe(topic); await S.fab.settle();
  R.alive = false; await S.trigger(); S.Ln.alive = false; R.alive = true; R.am._upstream.delete(topic);
  await R.am._sendSubscribe(topic); await S.fab.settle();
  check('(setup) a catch-up is open', !!R.am._catchUp.get(topic));
  // attempt 1: drop part 2
  const seenParts = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.payload?.snap) { seenParts.push(j.payload.snap.part); if (j.payload.snap.part === 2) return null; } return j; };
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  const total = seenParts.length ? Math.max(...seenParts) : 0;
  check('(setup) the snapshot is several numbered frames', total >= 3, JSON.stringify(seenParts));
  check('3 with ONE part lost nothing completes: the number is still frozen', !!R.am._catchUp.get(topic) && R.am._catchUp.get(topic).state === 'asked' && R.am._catchUpStats.completed === 0);
  // 6: an empty reply with no snap (a ping, a delegation) completes nothing
  await R.am._sendSubscribe(topic); await S.fab.settle();
  check('6 an ordinary reply that carries no snapshot number completes nothing', !!R.am._catchUp.get(topic) && R.am._catchUpStats.completed === 0);
  // attempt 2: reverse the order and send one part twice
  const held = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.payload?.snap) { held.push(j); return null; } return j; };
  S.fab.clock += CATCHUP_WAIT_MS + 1; R.am._catchUpTick(S.fab.clock);            // times out: back to waiting
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();                         // asks again
  S.fab.tap = null;
  check('3 the retry asks again under a NEW snapshot id', held.length >= 3 && held.every((j) => j.payload.snap.id === held[0].payload.snap.id));
  const before = rows.length;
  const deliver = async (j) => { await R.handlers.get('pubsub:deliver')(j.payload, j.meta); await S.fab.settle(); };
  const rev = held.slice().reverse();
  await deliver(rev[0]); await deliver(rev[0]);
  check('4 a part delivered TWICE, with others missing, completes nothing', !!R.am._catchUp.get(topic));
  for (const j of rev.slice(1)) await deliver(j);
  check('4 all parts in, in REVERSE order: complete, once', !R.am._catchUp.has(topic) && R.am._catchUpStats.completed === 1, JSON.stringify(R.am._catchUpStats));
  check('3/4 every one of W\'s messages reached the application exactly once', ids.every((id) => rows.filter((r) => r === id).length === 1) && rows.filter((r) => r === x2).length === 1, JSON.stringify({ rows: rows.length, before }));
}

{ // 7 — an explicit empty snapshot
  console.log('\n— a root that retains nothing');
  const { S, R, topic, tick } = await scene('reader-catch-up-empty');
  // W forgets everything it holds: caches and tombstones
  S.wRole.cache.length = 0; S.wRole.cacheIds.clear(); S.wRole.cacheBytes = 0; S.wRole.tombstones.clear();
  const frames = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.payload?.snap) frames.push(j.payload); return j; };
  await tick();
  check('7 an empty history is ONE explicit frame, part 1 of 1, no entries', frames.length === 1 && frames[0].snap.part === 1 && frames[0].snap.of === 1 && frames[0].msgs.length === 0, JSON.stringify(frames.map((f) => f.snap)));
  check('7 it completes; the number is the root\'s high water, which outlives what it retains', !R.am._catchUp.has(topic) && R.am._lastSeenTsByTopic.get(topic) === frames[0].snap.hw && frames[0].snap.hw === S.W.am._highWater(S.wRole) && R.am._catchUpStats.completed === 1, JSON.stringify({ n: R.am._lastSeenTsByTopic.get(topic), hw: frames[0]?.snap?.hw }));
}

{ // 10, 16 — every attempt fails; the flag is kept; the next attachment to the SAME root asks again
  console.log('\n— every attempt fails');
  const { S, R, topic, x1, x3, numberAtL, of } = await scene('reader-catch-up-fail');
  S.fab.tap = (j) => (j.type === 'pubsub:deliver' && j.payload?.snap ? null : j);       // no snapshot frame ever arrives
  for (let i = 0; i < CATCHUP_MAX_ATTEMPTS * 2 + 2 && R.am._catchUp.get(topic)?.state !== 'incomplete'; i++) { R.am._catchUpTick(S.fab.clock); await S.fab.settle(); S.fab.clock += CATCHUP_WAIT_MS * 16; }
  const cu = R.am._catchUp.get(topic);
  const warns = R.logs.filter((l) => l.ev === 'pubsub:reader-catch-up-incomplete');
  check('10 after the last attempt the topic is INCOMPLETE and says so once', !!cu && cu.state === 'incomplete' && cu.attempts === CATCHUP_MAX_ATTEMPTS && warns.length === 1 && warns[0].lvl === 'warn' && R.am._catchUpStats.failed === 1, JSON.stringify({ state: cu?.state, attempts: cu?.attempts, warns: warns.length }));
  check('10 the number is still frozen, and 1 and 3 are STILL missing: frozen fetches nothing', R.am._lastSeenTsByTopic.get(topic) === numberAtL && of(x1) === 0 && of(x3) === 0);
  // live traffic still arrives while incomplete
  S.fab.clock += 10;
  const env = await buildEnvelope({ topic: S.Lt.desc, message: { k: 50 }, seq: 50, identity: author, ts: S.fab.clock });
  await S.W.handlers.get('pubsub:pub')({ topicId: idHex(topic), json: JSON.stringify(env) }, S.meta(S.W)); await S.fab.settle();
  check('10 a live message still arrives, and does not move the frozen number', of(env.msgId) === 1 && R.am._lastSeenTsByTopic.get(topic) === numberAtL);
  // 16: the snapshot frames now get through; an ordinary renewal to the SAME root restarts it
  S.fab.tap = null;
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('16 with no new attachment nothing is asked again', R.am._catchUp.get(topic)?.state === 'incomplete');
  await R.am._sendSubscribe(topic); await S.fab.settle();                               // re-attachment, same root
  check('16 a re-attachment to the SAME root finds the flag still set and re-opens it', R.am._catchUp.get(topic)?.state === 'waiting', String(R.am._catchUp.get(topic)?.state));
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('16 the snapshot is asked for again, and 1 and 3, below the frozen number, ARRIVE', !R.am._catchUp.has(topic) && of(x1) === 1 && of(x3) === 1 && R.am._catchUpStats.completed === 1, JSON.stringify({ n1: of(x1), n3: of(x3) }));
}

{ // 17 — a live deletion overtakes an older snapshot part
  console.log('\n— a live deletion overtakes an older snapshot part');
  const { S, R, topic, x1, x3, dels, of } = await scene('reader-catch-up-overtake');
  const held = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.payload?.snap) { held.push(j); return null; } return j; };
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();                                 // the snapshot (with 1 in it) is cut and held
  S.fab.tap = null;
  await S.kill(S.W, x1, 1_000_000);                                                     // 1 is deleted at W, live, AFTER the cut
  check('(setup) the snapshot was cut with 1 in it, and is held; the deletion went out live', held.length >= 1 && held.some((j) => j.payload.msgs.some((m) => m.msgId === x1 && !m.del)) && !S.wRole.cacheIds.has(x1));
  for (const j of held) { await R.handlers.get('pubsub:deliver')(j.payload, j.meta); await S.fab.settle(); }
  check('17 the older part\'s copy of 1 is NOT delivered after its deletion; 3 is', of(x1) === 0 && of(x3) === 1 && !R.am._catchUp.has(topic), JSON.stringify({ n1: of(x1), n3: of(x3), dels: dels.length }));
}

{ // 9 — a second transition during a catch-up
  console.log('\n— a second change of root while one catch-up is open');
  const { S, R, topic, x1, x3, numberAtL, of } = await scene('reader-catch-up-second');
  const held = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.payload?.snap) { held.push(j); return null; } return j; };
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  S.fab.tap = null;
  const first = R.am._catchUp.get(topic).snapId;
  // the generation R is attached to names ANOTHER root: a second transition
  const a = R.am._attach.get(topic); const gen2 = { root: 'ff'.repeat(33), epoch: 1 };
  R.am._catchUpOnAttach(topic, a.gen, gen2, 'commit'); a.gen = gen2;
  const cu = R.am._catchUp.get(topic);
  check('9 a second transition abandons the attempt in flight and keeps the FIRST frozen number', cu.transition === 2 && cu.state === 'waiting' && cu.snapId === null && cu.frozen === numberAtL, JSON.stringify({ t: cu.transition, s: cu.state, f: cu.frozen }));
  for (const j of held) { await R.handlers.get('pubsub:deliver')(j.payload, j.meta); await S.fab.settle(); }
  check('9 the abandoned snapshot\'s parts complete nothing', !!R.am._catchUp.get(topic) && R.am._catchUpStats.completed === 0 && first !== null);
  // back under W: a third transition, then the snapshot completes
  await R.am._sendSubscribe(topic); await S.fab.settle();
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('9 the catch-up for the root it ends under completes; each message once', !R.am._catchUp.has(topic) && of(x1) === 1 && of(x3) === 1, JSON.stringify({ n1: of(x1), n3: of(x3), stats: R.am._catchUpStats }));
}

{ // 13 — two hundred readers, every draw FORCED to collide: the root's budget, no starvation, completion
  console.log('\n— two hundred readers ask in the same tick');
  const N = 200;
  const S = await splitScene('reader-catch-up-budget', { wOpts: { ...TL, maxDirect: 1000 }, lOpts: { ...TL, maxDirect: 1000 } });
  const PER = S.W.am._snapPerWindow;
  const topic = S.Lt.topicId;
  const x1 = await S.stamp(S.W, 1), x3 = await S.stamp(S.W, 3); await S.stamp(S.Ln, 2);
  const readers = [];
  for (let i = 0; i < N; i++) {
    const R = S.fab.addNode(await farId(S), { ...TL });
    const rows = []; R.am.onPubsubDelivery((t, json, msgId) => rows.push(msgId));
    R.am._upstream.set(topic, [idHex(S.lId)]); R.am._lastSeenTsByTopic.set(topic, 0);
    R.am.pubsubSubscribe(topic);
    readers.push({ R, rows });
  }
  await S.fab.settle();
  for (const r of readers) r.R.alive = false;
  await S.trigger(); S.Ln.alive = false;
  for (const r of readers) { r.R.alive = true; r.R.am._upstream.delete(topic); await r.R.am._sendSubscribe(topic); }
  await S.fab.settle();
  check('(setup) every reader has a catch-up open, and sits directly under W', readers.every((r) => !!r.R.am._catchUp.get(topic)) && S.wRole.children.size === 0, JSON.stringify({ open: readers.filter((r) => r.R.am._catchUp.get(topic)).length, children: S.wRole.children.size }));
  const perWindow = []; let served = 0, busy = 0, rounds = 0;
  while (readers.some((r) => r.R.am._catchUp.has(topic)) && rounds < 4 * N) {
    rounds++;
    const snaps = new Set();
    S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.payload?.snap) { if (j.payload.snap.busy) busy++; else snaps.add(j.payload.snap.id); } return j; };
    for (const r of readers) r.R.am._catchUpTick(S.fab.clock);                          // EVERY open reader asks in this one tick
    await S.fab.settle();
    perWindow.push(snaps.size); served += snaps.size;
    S.fab.clock += SNAP_WINDOW_MS;                                                      // the next budget window
  }
  S.fab.tap = null;
  const defers = readers.map((r) => r.R.logs.find((l) => l.ev === 'pubsub:reader-catch-up-complete')?.ctx?.defers ?? -1);
  const bound = Math.ceil(N / PER);
  check(`13 the root served at most ${PER} snapshots in any one window`, perWindow.every((n) => n <= PER) && Math.max(...perWindow) === PER, JSON.stringify({ max: Math.max(...perWindow), windows: perWindow.length }));
  check('13 EVERY reader completed; none failed', readers.every((r) => !r.R.am._catchUp.has(topic) && r.R.am._catchUpStats.completed === 1 && r.R.am._catchUpStats.failed === 0), JSON.stringify({ rounds, open: readers.filter((r) => r.R.am._catchUp.has(topic)).length, failed: readers.filter((r) => r.R.am._catchUpStats.failed).length }));
  check(`13 no reader was starved: each completed within ${bound} "later" answers, under the cap of ${CATCHUP_MAX_DEFERS}`, defers.every((d) => d >= 0 && d < bound) && bound <= CATCHUP_MAX_DEFERS, JSON.stringify({ maxDefers: Math.max(...defers), bound }));
  check('13 each got 1 and 3 exactly once; the root cut one snapshot per reader, no more', readers.every((r) => r.rows.filter((m) => m === x1).length === 1 && r.rows.filter((m) => m === x3).length === 1) && served === N, JSON.stringify({ served, busy }));
  check('13 a refused request cost one small frame with no entries', busy > 0 && S.logs(S.W, 'snapshot-deferred').length === busy, JSON.stringify({ busy, logged: S.logs(S.W, 'snapshot-deferred').length }));
}

{ // the serving side alone: no snapshot number without a request; a first attachment opens nothing
  console.log('\n— without a request');
  const S = await splitScene('reader-catch-up-plain', { wOpts: { ...TL }, lOpts: { ...TL } });
  const topic = S.Lt.topicId;
  await S.stamp(S.W, 1);
  const R = S.fab.addNode(await farId(S), { ...TL });
  const frames = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver') frames.push(j.payload); return j; };
  R.am._lastSeenTsByTopic.set(topic, 0);
  R.am.pubsubSubscribe(topic); await S.fab.settle();
  check('an ordinary subscribe is answered with no snapshot number', frames.length >= 1 && frames.every((f) => !('snap' in f)), JSON.stringify(frames.map((f) => Object.keys(f))));
  check('10 a first attachment opens no catch-up', !R.am._catchUp.has(topic) && R.am._catchUpStats.started === 0);
}

{ // 14 — a restart with a stored number, under (a): trust the saved position (David 2026-12-30)
  console.log('\n— a restart with a stored number');
  const { S, topic, x1, x3, numberAtL } = await scene('reader-catch-up-restart');
  // a NEW process: no attachment memory, the application hands back the number it saved
  const R2 = S.fab.addNode(await farId(S), { ...TL });
  const got = []; R2.am.onPubsubDelivery((t, json, msgId) => got.push(msgId));
  R2.am._lastSeenTsByTopic.set(topic, numberAtL);
  const frames = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.subscriberId === idHex(R2.id)) frames.push(j.payload); return j; };
  R2.am.pubsubSubscribe(topic); await S.fab.settle();
  R2.am._catchUpTick(S.fab.clock); await S.fab.settle();
  S.fab.tap = null;
  check('14 (a) the saved number is TRUSTED: no catch-up opens, and no snapshot is asked for', !R2.am._catchUp.has(topic) && R2.am._catchUpStats.started === 0 && frames.length >= 1 && frames.every((f) => !('snap' in f) && f.since === numberAtL), JSON.stringify(frames.map((f) => [f.since, f.snap])));
  check('14 (a) what is SKIPPED: 1 and 3, which W stamped below the saved number, do not arrive', got.filter((m) => m === x1 || m === x3).length === 0, String(got.length));
  check('14 (a) what is REPEATED: nothing', got.length === 0, String(got.length));
  S.fab.clock += 10;
  const env = await buildEnvelope({ topic: S.Lt.desc, message: { k: 60 }, seq: 60, identity: author, ts: S.fab.clock });
  await S.W.handlers.get('pubsub:pub')({ topicId: idHex(topic), json: JSON.stringify(env) }, S.meta(S.W)); await S.fab.settle();
  check('14 (a) a message stamped after it arrives', got.filter((m) => m === env.msgId).length === 1);
}

{ // r14 follow-up (Aster 9b66ab2e): a publisher's own refresh that ended UNSEEN is counted and said HERE, and nowhere else
  console.log('\n— a refresh the publisher never saw come back');
  const S = await splitScene('reader-catch-up-unconfirmed', { wOpts: { ...TL }, lOpts: { ...TL } });
  const topic = S.Lt.topicId;
  const P = S.fab.addNode(await farId(S), { ...TL });
  await S.fab.settle();
  if (!P.am._pendingPub) P.am._pendingPub = new Map();
  const old = S.fab.clock - 10 * 24 * 3600 * 1000;
  P.am._pendingPub.set('t:a', { topicBig: topic, msgId: 'a'.repeat(64), json: '{}', at: old, tries: 0, opId: '1'.repeat(32) });
  P.am._pendingPub.set('t:b', { topicBig: topic, msgId: 'b'.repeat(64), json: '{}', at: old, tries: 0, opId: '2'.repeat(32) });
  P.am._pendingPub.set('t:c', { topicBig: topic, msgId: 'c'.repeat(64), json: '{}', at: old, tries: 0 });               // an ordinary publish, no request
  const n0 = S.fab.sent.length;
  await P.am.refreshTick(); await S.fab.settle();
  const warns = P.logs.filter((l) => l.ev === 'pubsub:refresh-unconfirmed');
  check('two refreshes ended unseen: counted 2; an ordinary publish that ended is not counted', P.am._refreshStats.unconfirmed === 2 && P.am._pendingPub.size === 0, JSON.stringify(P.am._refreshStats));
  check('said ONCE (one warn line a minute at most), and the word is "unconfirmed"', warns.length === 1 && warns[0].lvl === 'warn' && warns[0].ctx.total >= 1, JSON.stringify(warns.map((w) => w.ctx)));
  const out = S.fab.sent.slice(n0).filter((j) => /refresh|ack|unconfirmed/i.test(j.type) || JSON.stringify(j.payload || {}).includes('unconfirmed'));
  check('NOTHING about it left this node: no frame names it', out.length === 0, JSON.stringify(out.map((j) => j.type)));
}

{ // r17 (Orion e1aa81f2 said "pick up on the next renewal"): a QUIET renewal is not answered; the retry is timed
  console.log('\n— incomplete, and nothing new to renew');
  const { S, R, topic, x1, x3, of } = await scene('reader-catch-up-retry');
  S.fab.tap = (j) => (j.type === 'pubsub:deliver' && j.payload?.snap ? null : j);
  for (let i = 0; i < CATCHUP_MAX_ATTEMPTS * 2 + 2 && R.am._catchUp.get(topic)?.state !== 'incomplete'; i++) { R.am._catchUpTick(S.fab.clock); await S.fab.settle(); S.fab.clock += CATCHUP_WAIT_MS * 16; }
  S.fab.tap = null;
  check('(setup) incomplete', R.am._catchUp.get(topic)?.state === 'incomplete');
  const t0 = R.am._catchUp.get(topic).incompleteAt; S.fab.clock = t0 + 1000;
  const got = []; S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.meta?.targetId === R.id) got.push(j); return j; };
  await R.am._sendSubscribe(topic); await S.fab.settle(); R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('a renewal with nothing new is NOT answered, so it re-arms nothing', R.am._catchUp.get(topic)?.state === 'incomplete' && of(x1) === 0, JSON.stringify({ state: R.am._catchUp.get(topic)?.state, answers: got.length }));
  S.fab.tap = null;
  S.fab.clock = t0 + CATCHUP_RETRY_MS - 1; R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('just short of the retry time: still nothing asked', R.am._catchUp.get(topic)?.state === 'incomplete');
  S.fab.clock = t0 + CATCHUP_RETRY_MS + CATCHUP_WAIT_MS * 16; R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('at the retry time it asks ONCE more by itself, and completes', !R.am._catchUp.has(topic) && of(x1) === 1 && of(x3) === 1 && R.am._catchUpStats.completed === 1, JSON.stringify({ state: R.am._catchUp.get(topic)?.state, n1: of(x1) }));
}

// ── r16 (Aster 9048bd49) ──────────────────────────────────────────────

{ // ONLY THE ROOT cuts a snapshot: a child missing a MIDDLE row, its last stamp equal to the root's
  console.log('\n— a reader under a child whose cache has a hole');
  const S = await splitScene('reader-catch-up-child', { wOpts: { ...TL }, lOpts: { ...TL } });
  const topic = S.Lt.topicId;
  const x1 = await S.stamp(S.W, 1), x3 = await S.stamp(S.W, 3), x2 = await S.stamp(S.Ln, 2);
  const R = S.fab.addNode(await farId(S), { ...TL });
  const rows = []; R.am.onPubsubDelivery((t, json, msgId) => rows.push(msgId));
  const of = (id) => rows.filter((m) => m === id).length;
  R.am._upstream.set(topic, [idHex(S.lId)]); R.am._lastSeenTsByTopic.set(topic, 0);
  R.am.pubsubSubscribe(topic); await S.fab.settle();
  R.alive = false; await S.trigger();
  // L is now W's CHILD and stays up. It loses x3, the middle row; its newest stamp is still the root's.
  const i3 = S.lRole.cache.findIndex((c) => c.msgId === x3);
  check('(setup) after the merge L is W\'s child and holds 1, 2 and 3', S.lRole.isRoot === false && i3 >= 0 && S.lRole.cacheIds.has(x1) && S.lRole.cacheIds.has(x2));
  S.lRole.cache.splice(i3, 1); S.lRole.cacheIds.delete(x3);
  check('(setup) the child now misses the MIDDLE row; its high water equals the root\'s', !S.lRole.cacheIds.has(x3) && S.Ln.am._highWater(S.lRole) === S.W.am._highWater(S.wRole), JSON.stringify({ l: S.Ln.am._highWater(S.lRole), w: S.W.am._highWater(S.wRole) }));
  R.alive = true;                                                                       // R returns, still pinned to L
  const frames = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.payload?.snap) frames.push({ from: j.payload.from, to: j.to, snap: j.payload.snap, n: (j.payload.msgs || []).length }); return j; };
  await R.am._sendSubscribe(topic); await S.fab.settle();
  const live = await S.stamp(S.W, 20);                                                  // a live message comes down through the child, under W's generation
  check('R, still under the CHILD, has a catch-up open for W (since r22 its own renewal is answered when its parent\'s root changed; before, a live frame naming W opened it)', of(live) === 1 && !!R.am._catchUp.get(topic) && R.am._attach.get(topic)?.from === idHex(S.lId) && R.am._catchUp.get(topic).root === idHex(S.wId), JSON.stringify({ cu: !!R.am._catchUp.get(topic), from: R.am._attach.get(topic)?.from?.slice(0, 6) }));
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  S.fab.tap = null;
  const cutBy = new Set(frames.filter((f) => Number.isInteger(f.snap.part)).map((f) => f.from));
  check('the child cut NO snapshot of its own: it said "passed up" in one frame', frames.filter((f) => f.snap.via === true && f.from === idHex(S.lId)).length === 1 && S.Ln.am._snapStats.served === 0 && S.Ln.am._snapStats.proxied === 1, JSON.stringify(frames.map((f) => [f.from.slice(0, 4), f.snap.via, f.snap.part, f.n])));
  check('the ROOT cut it once, and the child passed its numbered frames down', S.W.am._snapStats.served === 1 && cutBy.has(idHex(S.wId)) && cutBy.has(idHex(S.lId)), JSON.stringify([...cutBy].map((x) => x.slice(0, 4))));
  check('R has the row the child was missing: 1 and 3 once each, 2 not again', of(x1) === 1 && of(x3) === 1 && of(x2) === 1 && !R.am._catchUp.has(topic) && R.am._catchUpStats.completed === 1, JSON.stringify({ n1: of(x1), n3: of(x3), n2: of(x2), cu: R.am._catchUp.get(topic)?.state }));
  check('and the child has it back too', S.lRole.cacheIds.has(x3));
}

{ // ONE high water per snapshot
  console.log('\n— a snapshot whose parts disagree');
  const S = await splitScene('reader-catch-up-hw', { wOpts: { ...TL }, lOpts: { ...TL } });
  const topic = S.Lt.topicId;
  const ids = []; for (const k of [1, 3, 5, 7, 9, 11]) ids.push(await S.stamp(S.W, k, 13_000));
  await S.stamp(S.Ln, 2);
  const R = S.fab.addNode(await farId(S), { ...TL });
  const rows = []; R.am.onPubsubDelivery((t, json, msgId) => rows.push(msgId));
  R.am._upstream.set(topic, [idHex(S.lId)]); R.am._lastSeenTsByTopic.set(topic, 0);
  R.am.pubsubSubscribe(topic); await S.fab.settle();
  R.alive = false; await S.trigger(); S.Ln.alive = false; R.alive = true; R.am._upstream.delete(topic);
  await R.am._sendSubscribe(topic); await S.fab.settle();
  const frozen = R.am._lastSeenTsByTopic.get(topic);
  let n = 0;
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.payload?.snap && Number.isInteger(j.payload.snap.part) && j.payload.snap.part === j.payload.snap.of && n++ === 0) return { ...j, payload: { ...j.payload, snap: { ...j.payload.snap, hw: j.payload.snap.hw + 777 } } }; return j; };
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('the LAST part names another high water: nothing completes, the number does not move', !!R.am._catchUp.get(topic) && R.am._catchUpStats.completed === 0 && R.am._lastSeenTsByTopic.get(topic) === frozen && R.logs.filter((l) => l.ev === 'pubsub:reader-catch-up-inconsistent').length === 1, JSON.stringify({ cu: R.am._catchUp.get(topic)?.state, n: R.am._lastSeenTsByTopic.get(topic), frozen }));
  S.fab.tap = null;
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  const hw = S.W.am._highWater(S.wRole);
  check('the retry, one cut, completes at the ROOT\'s high water', !R.am._catchUp.has(topic) && R.am._lastSeenTsByTopic.get(topic) === hw && R.am._catchUpStats.completed === 1, JSON.stringify({ n: R.am._lastSeenTsByTopic.get(topic), hw }));
  check('each message once', ids.every((id) => rows.filter((m) => m === id).length === 1));
}

{ // the byte bound is a DEBT
  console.log('\n— a cache larger than the byte bound');
  const BOUND = 20_000;
  const S = await splitScene('reader-catch-up-debt', { wOpts: { ...TL, snapBytesPerWindow: BOUND }, lOpts: { ...TL } });
  for (const k of [1, 3, 5, 7, 9, 11]) await S.stamp(S.W, k, 13_000);
  const cost = S.wRole.cacheBytes, windows = Math.ceil(cost / BOUND);
  check('(setup) the cache is several times the bound', cost > 3 * BOUND, JSON.stringify({ cost, BOUND }));
  const t0 = S.fab.clock;
  check('the first snapshot is served WHOLE, over the bound, and the overshoot is counted', S.W.am._snapBudget(S.wRole) === true && S.W.am._snapStats.overshootMax === cost - BOUND, JSON.stringify(S.W.am._snapStats));
  let served = 1, refused = 0;
  for (let i = 1; i < windows; i++) { S.fab.clock = t0 + i * SNAP_WINDOW_MS; if (S.W.am._snapBudget(S.wRole)) served++; else refused++; }
  check(`no other is cut for the ${windows - 1} windows the debt covers`, served === 1 && refused === windows - 1, JSON.stringify({ served, refused, windows }));
  S.fab.clock = t0 + windows * SNAP_WINDOW_MS;
  check('then one is cut again: over time the root sends no more than its bound per window', S.W.am._snapBudget(S.wRole) === true && S.W.am._snapStats.served === 2 && S.W.am._snapStats.bytes === 2 * cost && S.W.am._snapStats.deferred === refused, JSON.stringify(S.W.am._snapStats));
}

{ // an earlier kernel above, then a capable root
  console.log('\n— one unnumbered replay, then a root that numbers');
  const { S, R, topic, x1, x3, of } = await scene('reader-catch-up-legacy');
  // W behaves as an earlier kernel: it never sees the request and numbers nothing
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.snap) { const { snap, ...rest } = j.payload; return { ...j, payload: rest }; } return j; };
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  const warns = () => R.logs.filter((l) => l.ev === 'pubsub:reader-catch-up-incomplete');
  check('one unnumbered replay: the rows arrive, it is RECORDED incomplete, and it is not asked again', of(x1) === 1 && of(x3) === 1 && !R.am._catchUp.has(topic) && R.am._catchUpStats.failed === 1 && warns().length === 1 && warns()[0].ctx.why === 'server-unnumbered', JSON.stringify({ n1: of(x1), stats: R.am._catchUpStats }));
  S.fab.tap = null;
  // a later change of root, to one that numbers
  const a = R.am._attach.get(topic); const gen2 = { root: 'ff'.repeat(33), epoch: 1 };
  R.am._catchUpOnAttach(topic, a.gen, gen2, 'commit'); a.gen = gen2;
  await R.am._sendSubscribe(topic); await S.fab.settle();
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();                                 // the answer names W: one more change of root, and that attempt is abandoned
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();                                 // asked of W as W
  check('a later change to a root that numbers: asked, numbered, COMPLETE; nothing delivered twice', !R.am._catchUp.has(topic) && R.am._catchUpStats.completed === 1 && R.am._lastSeenTsByTopic.get(topic) === S.W.am._highWater(S.wRole) && of(x1) === 1 && of(x3) === 1, JSON.stringify({ stats: R.am._catchUpStats, cu: R.am._catchUp.get(topic)?.state }));
}

// ── r17 (Aster 4c464f28) ──────────────────────────────────────────────

// R reads L; the roots merge while R is away; L stays up as W's child; R is back, still pinned to L.
async function childScene(name, lExtra = {}) {
  const S = await splitScene(name, { wOpts: { ...TL }, lOpts: { ...TL, ...lExtra } });
  const topic = S.Lt.topicId;
  const x1 = await S.stamp(S.W, 1), x3 = await S.stamp(S.W, 3), x2 = await S.stamp(S.Ln, 2);
  const R = S.fab.addNode(await farId(S), { ...TL });
  const rows = []; R.am.onPubsubDelivery((t, json, msgId) => rows.push(msgId));
  const of = (id) => rows.filter((m) => m === id).length;
  R.am._upstream.set(topic, [idHex(S.lId)]); R.am._lastSeenTsByTopic.set(topic, 0);
  R.am.pubsubSubscribe(topic); await S.fab.settle();
  const oldGen = { ...R.am._attach.get(topic).gen };
  R.alive = false; await S.trigger(); R.alive = true;
  return { S, R, topic, x1, x2, x3, rows, of, oldGen };
}
const holdSnaps = (S, R, held) => (j) => { if (j.type === 'pubsub:deliver' && j.meta?.targetId === R.id && j.payload?.snap && Number.isInteger(j.payload.snap.part)) { held.push(j); return null; } return j; };

{ // a hint schedules a check; it never replaces work in flight
  console.log('\n— delayed old-parent data during an active catch-up');
  const { S, R, topic, x1, x3, of, oldGen } = await childScene('reader-catch-up-hint');
  await S.stamp(S.W, 20);                                                               // the parent names W: the hint
  const cu0 = R.am._catchUp.get(topic);
  check('(setup) the hint opened ONE catch-up, marked as a hint', cu0?.hinted === true && cu0.transition === 1 && R.am._catchUpStats.started === 1, JSON.stringify({ hinted: cu0?.hinted }));
  const held = []; S.fab.tap = holdSnaps(S, R, held);
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  S.fab.tap = null;
  const cu1 = R.am._catchUp.get(topic);
  const mark = { id: cu1.snapId, attempts: cu1.attempts, transition: cu1.transition };
  check('(setup) asked; the answer came through the attachment and CONFIRMED the root; the parts are held back', cu1.state === 'asked' && cu1.hinted === false && cu1.root === idHex(S.wId) && held.length >= 1 && R.am._attach.get(topic).gen.root === idHex(S.wId), JSON.stringify({ state: cu1.state, hinted: cu1.hinted, held: held.length }));
  // a DELAYED frame from the same parent, cut before the merge: it names the OLD root
  const oldFrame = () => R.handlers.get('pubsub:deliver')({ topicId: idHex(topic), from: idHex(S.lId), msgs: [], gen: { ...oldGen } }, held[0].meta);
  await oldFrame(); await S.fab.settle();
  const cu2 = R.am._catchUp.get(topic);
  check('the delayed old-parent frame REPLACES NOTHING: same record, same request, same attempts', cu2 === cu1 && cu2.snapId === mark.id && cu2.attempts === mark.attempts && cu2.transition === mark.transition && cu2.state === 'asked' && R.am._catchUpStats.started === 1, JSON.stringify({ t: cu2?.transition, state: cu2?.state, started: R.am._catchUpStats.started }));
  for (const j of held) { await R.handlers.get('pubsub:deliver')(j.payload, j.meta); await S.fab.settle(); }
  check('the held parts then complete it: 1 and 3 once each', !R.am._catchUp.has(topic) && of(x1) === 1 && of(x3) === 1 && R.am._catchUpStats.completed === 1);
  // after it: old and new frames interleaved
  for (let i = 0; i < 5; i++) { await oldFrame(); await S.stamp(S.W, 30 + i); }
  check('old and new frames interleaved afterwards open NOTHING inside the reader\'s hint budget', !R.am._catchUp.has(topic) && R.am._catchUpStats.started === 1 && R.am._catchUpStats.hintsHeld >= 1, JSON.stringify(R.am._catchUpStats));
  // past the budget a FALSE hint costs one check, corrected through the attachment
  S.fab.clock += CATCHUP_HINT_MIN_MS + 1;
  await oldFrame(); await S.fab.settle();
  const cu3 = R.am._catchUp.get(topic);
  check('past the budget a false hint schedules ONE check', cu3?.hinted === true && cu3.root === oldGen.root && R.am._catchUpStats.started === 2);
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('the attachment answers W: the record is corrected, not reset, and the check completes; nothing delivered twice', !R.am._catchUp.has(topic) && R.am._catchUpRoot.get(topic) === idHex(S.wId) && R.am._catchUpStats.completed === 2 && of(x1) === 1 && of(x3) === 1 && R.logs.filter((l) => l.ev === 'pubsub:reader-catch-up-hint-corrected').length === 1, JSON.stringify({ stats: R.am._catchUpStats, root: R.am._catchUpRoot.get(topic)?.slice(0, 6) }));
}

{ // the request a child passed up is LOST above it
  console.log('\n— the passed-up request is lost above the child');
  const { S, R, topic, x1, x3, of } = await childScene('reader-catch-up-uploss');
  await S.stamp(S.W, 20);
  let dropped = 0;
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.snap && j.payload.subscriberId === idHex(S.lId) && dropped === 0) { dropped++; return null; } return j; };
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('the child said "passed up"; its request to the root was lost; nothing completes', dropped === 1 && R.am._catchUp.get(topic)?.state === 'asked' && S.W.am._snapStats.served === 0 && of(x1) === 0);
  S.fab.clock += CATCHUP_WAIT_MS + 1; R.am._catchUpTick(S.fab.clock); await S.fab.settle();   // times out: waiting
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();                                       // asks again, a new id
  S.fab.tap = null;
  check('the reader\'s own retry brings it back: second attempt, root cut once, complete', !R.am._catchUp.has(topic) && of(x1) === 1 && of(x3) === 1 && S.W.am._snapStats.served === 1 && S.Ln.am._snapStats.proxied === 2 && R.logs.find((l) => l.ev === 'pubsub:reader-catch-up-complete')?.ctx.attempts === 2, JSON.stringify({ state: R.am._catchUp.get(topic)?.state, served: S.W.am._snapStats.served, proxied: S.Ln.am._snapStats.proxied }));
}

{ // TWO child levels: W <- L <- C <- R
  console.log('\n— two child levels');
  const S = await splitScene('reader-catch-up-chain', { wOpts: { ...TL }, lOpts: { ...TL, maxDirect: 2 } });
  const topic = S.Lt.topicId;
  const x1 = await S.stamp(S.W, 1), x3 = await S.stamp(S.W, 3), x2 = await S.stamp(S.Ln, 2);
  const nodes = []; for (let i = 0; i < 4; i++) nodes.push(S.fab.addNode(await farId(S), { ...TL }));
  const rowsOf = new Map();
  for (const n of nodes) { const rows = []; rowsOf.set(n, rows); n.am.onPubsubDelivery((t, json, msgId) => rows.push(msgId)); n.am._upstream.set(topic, [idHex(S.lId)]); n.am._lastSeenTsByTopic.set(topic, 0); n.am.pubsubSubscribe(topic); await S.fab.settle(); }
  const C = nodes.find((n) => n.am.axonRoles.get(topic) && !n.am.axonRoles.get(topic).isRoot);
  const R = C && nodes.find((n) => n !== C && (n.am._upstream.get(topic) || [])[0] === idHex(C.id));
  check('(setup) L promoted a child C, and a reader R sits under C: L <- C <- R', !!C && !!R && S.lRole.children.has(idHex(C.id)) && R.am._attach.get(topic)?.from === idHex(C.id), JSON.stringify({ C: !!C, R: !!R }));
  const rows = rowsOf.get(R); const of = (id) => rows.filter((m) => m === id).length;
  check('(setup) R read 2 and has a number', of(x2) === 1 && R.am._lastSeenTsByTopic.get(topic) > 0);
  for (const n of nodes) if (n !== C) n.alive = false;
  await S.trigger();
  for (const n of nodes) n.alive = true;
  check('(setup) the roots merged; L is W\'s child; R did not get 1 or 3', S.logs(S.W, 'merge-complete').length === 1 && S.lRole.isRoot === false && of(x1) === 0 && of(x3) === 0, JSON.stringify({ n1: of(x1), n3: of(x3) }));
  const live = await S.stamp(S.W, 20);
  check('a live message comes down W -> L -> C -> R. C still carries L\'s generation, so R is told nothing yet', of(live) === 1 && !R.am._catchUp.get(topic) && C.am._genCarried(C.am.axonRoles.get(topic))?.root === idHex(S.lId), JSON.stringify({ live: of(live), cu: !!R.am._catchUp.get(topic) }));
  // C reads the topic too: ITS parent named W, so its own catch-up opened; its request is answered through its attachment
  check('C, one level down, was told by L and has its own catch-up open', !!C.am._catchUp.get(topic));
  C.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('C\'s request re-attached it under W\'s generation, and completed from the root', !C.am._catchUp.has(topic) && C.am._genCarried(C.am.axonRoles.get(topic))?.root === idHex(S.wId) && S.W.am._snapStats.served === 1, JSON.stringify({ gen: C.am._genCarried(C.am.axonRoles.get(topic))?.root?.slice(0, 6), served: S.W.am._snapStats.served }));
  const live2 = await S.stamp(S.W, 21);
  check('the next live message reaches R under W\'s name: a catch-up opens at R', of(live2) === 1 && !!R.am._catchUp.get(topic), JSON.stringify({ live: of(live2), cu: !!R.am._catchUp.get(topic) }));
  S.fab.clock += SNAP_WINDOW_MS;
  const before = { w: S.W.am._snapStats.served, l: S.Ln.am._snapStats.proxied, c: C.am._snapStats.proxied };
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  const cRole = C.am.axonRoles.get(topic);
  check('R\'s request went UP two levels and the ROOT cut it; neither child cut one', S.W.am._snapStats.served === before.w + 1 && S.Ln.am._snapStats.served === 0 && C.am._snapStats.served === 0 && C.am._snapStats.proxied === before.c + 1 && S.Ln.am._snapStats.proxied === before.l + 1, JSON.stringify({ w: S.W.am._snapStats, l: S.Ln.am._snapStats, c: C.am._snapStats }));
  check('R has 1 and 3 once each, complete, at the root\'s high water', !R.am._catchUp.has(topic) && of(x1) === 1 && of(x3) === 1 && of(x2) === 1 && R.am._lastSeenTsByTopic.get(topic) === S.W.am._highWater(S.wRole), JSON.stringify({ n1: of(x1), n3: of(x3), state: R.am._catchUp.get(topic)?.state, croleSubs: cRole?.subscribers.size }));
}

{ // an OVERLOADED root hands the new seat to a child: the snapshot is the root's all the same
  console.log('\n— an overloaded root hands the seat off');
  const S = await splitScene('reader-catch-up-handoff', { wOpts: { ...TL, maxDirect: 1 }, lOpts: { ...TL } });
  const topic = S.Lt.topicId;
  const x1 = await S.stamp(S.W, 1), x3 = await S.stamp(S.W, 3), x2 = await S.stamp(S.Ln, 2);
  await S.trigger();
  if (!S.wRole.children.has(idHex(S.lId))) S.wRole.children.add(idHex(S.lId));              // L is W's one seat, and a child relay
  check('(setup) W is full: one seat, L, a child relay', S.wRole.subscribers.size === 1 && S.wRole.subscribers.has(idHex(S.lId)) && S.wRole.children.has(idHex(S.lId)));
  const N = S.fab.addNode(await farId(S), { ...TL });
  const out = [];
  S.fab.tap = (j) => { if (j.meta?.targetId === N.id || j.type === 'pubsub:delegate' || j.type === 'pubsub:adopt') out.push(j); return j; };
  const snapId = 'ab'.repeat(8);
  await S.W.handlers.get('pubsub:sub')({ topicId: idHex(topic), subscriberId: idHex(N.id), since: 0, snap: snapId, attach: 'cd'.repeat(8) }, S.meta(S.W));
  await S.fab.settle();
  S.fab.tap = null;
  const parts = out.filter((j) => j.type === 'pubsub:deliver' && j.payload?.snap?.id === snapId);
  const bodies = parts.flatMap((j) => j.payload.msgs.filter((m) => !m.del).map((m) => m.msgId));
  check('W did NOT seat the newcomer: it handed it to its child', !S.wRole.subscribers.has(idHex(N.id)) && out.some((j) => j.type === 'pubsub:deliver' && j.payload?.delegate === idHex(S.lId)), JSON.stringify(out.map((j) => [j.type, j.payload?.delegate?.slice(0, 4), j.payload?.snap])));
  check('and FIRST served the numbered snapshot ITSELF: every part from W, all of 1, 2 and 3', parts.length >= 1 && parts.every((j) => j.payload.from === idHex(S.wId) && Number.isInteger(j.payload.snap.part) && j.payload.snap.hw === S.W.am._highWater(S.wRole)) && [x1, x2, x3].every((id) => bodies.includes(id)) && S.W.am._snapStats.served === 1, JSON.stringify({ parts: parts.length, bodies: bodies.length }));
}

// ── r18 (Aster 3481ccc3, Orion 36b7670e) ──────────────────────────────

{ // W <- L <- C <- R, C RELAY-ONLY, echo off (the default), NO new writes
  console.log('\n— a relay-only child, and no new writes');
  const S = await splitScene('reader-catch-up-relayonly', { wOpts: { ...TL }, lOpts: { ...TL, maxDirect: 2 } });
  const topic = S.Lt.topicId;
  const x1 = await S.stamp(S.W, 1), x3 = await S.stamp(S.W, 3), x2 = await S.stamp(S.Ln, 2);
  const nodes = []; for (let i = 0; i < 4; i++) nodes.push(S.fab.addNode(await farId(S), { ...TL }));
  const rowsOf = new Map();
  for (const n of nodes) { const rows = []; rowsOf.set(n, rows); n.am.onPubsubDelivery((t, json, msgId) => rows.push(msgId)); n.am._upstream.set(topic, [idHex(S.lId)]); n.am._lastSeenTsByTopic.set(topic, 0); n.am.pubsubSubscribe(topic); await S.fab.settle(); }
  const C = nodes.find((n) => n.am.axonRoles.get(topic) && !n.am.axonRoles.get(topic).isRoot);
  const R = C && nodes.find((n) => n !== C && (n.am._upstream.get(topic) || [])[0] === idHex(C.id));
  const rows = rowsOf.get(R); const of = (id) => rows.filter((m) => m === id).length;
  C.am.mySubscriptions.delete(topic);                                                   // C stops reading: it only relays
  const cRole = C.am.axonRoles.get(topic);
  check('(setup) L <- C <- R; C is RELAY-ONLY (a role, no subscription); echo is off at every node', !!C && !!R && !C.am.mySubscriptions.has(topic) && cRole.subscribers.has(idHex(R.id)) && [S.W, S.Ln, C, R].every((n) => !n.am._attachEcho));
  const oldGen = { ...C.am._attach.get(topic).gen };
  for (const n of nodes) if (n !== C) n.alive = false;                                  // R is away for the merge; C stays up
  await S.trigger();
  for (const n of nodes) n.alive = true;
  check('(setup) merged. C was told of W on data frames, and still carries L\'s generation down; R missed 1 and 3', S.lRole.isRoot === false && C.am._genCarried(cRole)?.root === idHex(S.lId) && of(x1) === 0 && of(x3) === 0 && of(x2) === 1, JSON.stringify({ gen: C.am._genCarried(cRole)?.root?.slice(0, 6), n1: of(x1) }));
  check('C is scheduled to REVALIDATE its attachment, once', C.am._revalidate?.get(topic)?.state === 'waiting' && C.am._catchUpStats.revalidations === 1, JSON.stringify(C.am._revalidate?.get(topic) || null));
  const pubs = S.frames('pubsub:pub').length;
  const seen = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.revalidate) seen.push('ask'); if (j.type === 'pubsub:deliver' && j.meta?.targetId === C.id && j.payload?.attach && !j.payload.snap) seen.push('answer:' + (j.payload.msgs || []).length); return j; };
  // ordinary ticks, nothing else: C, then R
  C.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('C asked with a nonce and "answer me even with nothing new"; L answered with a nonce and NO rows', seen.join(',') === 'ask,answer:0', seen.join(','));
  check('C\'s attachment now names W, by a nonce-bearing answer; the revalidation is closed', C.am._attach.get(topic).gen.root === idHex(S.wId) && C.am._genCarried(cRole).root === idHex(S.wId) && !C.am._revalidate.has(topic));
  check('C passed the CONFIRMED generation down: R, told by its parent, has a catch-up open', !!R.am._catchUp.get(topic), JSON.stringify({ cu: !!R.am._catchUp.get(topic) }));
  S.fab.tap = null;
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('R AUTOMATICALLY recovers the rows it missed: 1 and 3 once each, cut by the ROOT', !R.am._catchUp.has(topic) && of(x1) === 1 && of(x3) === 1 && of(x2) === 1 && S.W.am._snapStats.served === 1 && C.am._snapStats.served === 0 && S.Ln.am._snapStats.served === 0, JSON.stringify({ n1: of(x1), n3: of(x3), state: R.am._catchUp.get(topic)?.state, w: S.W.am._snapStats.served }));
  check('with NO new write anywhere', S.frames('pubsub:pub').length === pubs);
  // a DELAYED frame of the former generation, at C and at R
  const before = { rows: rows.length, cRoot: C.am._attach.get(topic).gen.root, rRoot: R.am._catchUpRoot.get(topic), reval: C.am._catchUpStats.revalidations, started: R.am._catchUpStats.started };
  const meta = (n) => ({ targetId: n.id, isTerminal: true, hopCount: 1, fromId: idHex(S.lId) });
  await C.handlers.get('pubsub:deliver')({ topicId: idHex(topic), from: idHex(S.lId), msgs: [], gen: { ...oldGen } }, meta(C)); await S.fab.settle();
  await R.handlers.get('pubsub:deliver')({ topicId: idHex(topic), from: idHex(C.id), msgs: [], gen: { ...oldGen } }, meta(R)); await S.fab.settle();
  C.am._catchUpTick(S.fab.clock); R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('a DELAYED frame of the former generation rolls nothing back: C and R still name W, no row lost or repeated', C.am._attach.get(topic).gen.root === before.cRoot && C.am._genCarried(cRole).root === idHex(S.wId) && R.am._catchUpRoot.get(topic) === before.rRoot && rows.length === before.rows, JSON.stringify({ c: C.am._attach.get(topic).gen.root.slice(0, 6), rows: rows.length }));
  check('and inside the budget it starts no second revalidation and no second catch-up', C.am._catchUpStats.revalidations === before.reval && R.am._catchUpStats.started === before.started && !C.am._revalidate.has(topic) && !R.am._catchUp.has(topic), JSON.stringify({ reval: C.am._catchUpStats.revalidations, started: R.am._catchUpStats.started }));
}

{ // the revalidation's answer is LOST: bounded retries, then it gives up and says so
  console.log('\n— the revalidation is not answered');
  const S = await splitScene('reader-catch-up-reval-lost', { wOpts: { ...TL }, lOpts: { ...TL, maxDirect: 2 } });
  const topic = S.Lt.topicId;
  await S.stamp(S.W, 1); await S.stamp(S.Ln, 2);
  const nodes = []; for (let i = 0; i < 4; i++) nodes.push(S.fab.addNode(await farId(S), { ...TL }));
  for (const n of nodes) { n.am._upstream.set(topic, [idHex(S.lId)]); n.am._lastSeenTsByTopic.set(topic, 0); n.am.pubsubSubscribe(topic); await S.fab.settle(); }
  const C = nodes.find((n) => n.am.axonRoles.get(topic) && !n.am.axonRoles.get(topic).isRoot);
  C.am.mySubscriptions.delete(topic);
  for (const n of nodes) if (n !== C) n.alive = false;
  await S.trigger();
  let asks = 0;
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.revalidate) { asks++; return null; } return j; };
  for (let i = 0; i < CATCHUP_MAX_ATTEMPTS * 2 + 4; i++) { C.am._catchUpTick(S.fab.clock); await S.fab.settle(); S.fab.clock += CATCHUP_WAIT_MS * 16; }
  S.fab.tap = null;
  const warns = C.logs.filter((l) => l.ev === 'pubsub:relay-revalidate-failed');
  check(`it asked ${CATCHUP_MAX_ATTEMPTS} times and stopped: one warn, the record gone, the attachment unchanged`, asks === CATCHUP_MAX_ATTEMPTS && warns.length === 1 && warns[0].lvl === 'warn' && !C.am._revalidate.has(topic) && C.am._attach.get(topic).gen.root === idHex(S.lId), JSON.stringify({ asks, warns: warns.length }));
}

// ── r20 (Aster 19ef1423) ──────────────────────────────────────────────

// W <- L <- C <- R with C relay-only, merged while R was away. Returns after the merge, before any tick.
async function relayOnlyScene(name) {
  const S = await splitScene(name, { wOpts: { ...TL }, lOpts: { ...TL, maxDirect: 2 } });
  const topic = S.Lt.topicId;
  const x1 = await S.stamp(S.W, 1), x3 = await S.stamp(S.W, 3), x2 = await S.stamp(S.Ln, 2);
  const nodes = []; for (let i = 0; i < 4; i++) nodes.push(S.fab.addNode(await farId(S), { ...TL }));
  const rowsOf = new Map();
  for (const n of nodes) { const rows = []; rowsOf.set(n, rows); n.am.onPubsubDelivery((t, json, msgId) => rows.push(msgId)); n.am._upstream.set(topic, [idHex(S.lId)]); n.am._lastSeenTsByTopic.set(topic, 0); n.am.pubsubSubscribe(topic); await S.fab.settle(); }
  const C = nodes.find((n) => n.am.axonRoles.get(topic) && !n.am.axonRoles.get(topic).isRoot);
  const R = nodes.find((n) => n !== C && (n.am._upstream.get(topic) || [])[0] === idHex(C.id));
  const rows = rowsOf.get(R); const of = (id) => rows.filter((m) => m === id).length;
  C.am.mySubscriptions.delete(topic);
  const oldGen = { ...C.am._attach.get(topic).gen };
  for (const n of nodes) if (n !== C) n.alive = false;
  await S.trigger();
  for (const n of nodes) n.alive = true;
  const meta = (n) => ({ targetId: n.id, isTerminal: true, hopCount: 1, fromId: idHex(S.lId) });
  return { S, topic, C, R, rows, of, x1, x2, x3, oldGen, meta };
}

{ // an ORDINARY accepted deliver, same root, no nonce, must not cancel a pending revalidation
  console.log('\n— an ordinary same-root delivery before the ask');
  const { S, topic, C, R, of, x1, x3, oldGen, meta } = await relayOnlyScene('reader-catch-up-reval-forward');
  check('(setup) C has a revalidation pending, not yet asked', C.am._revalidate.get(topic)?.state === 'waiting');
  // an ordinary frame from the attached parent under the generation C is attached to: accepted, no nonce
  const logsBefore = C.logs.length;
  await C.handlers.get('pubsub:deliver')({ topicId: idHex(topic), from: idHex(S.lId), msgs: [], gen: { ...oldGen } }, meta(C)); await S.fab.settle();
  const ignored = C.logs.slice(logsBefore).filter((l) => l.ev === 'pubsub:deliver-attachment-ignored').length;
  check('(setup) that frame was ACCEPTED through the attachment (not the data-only branch), with no nonce', ignored === 0, String(ignored));
  check('the pending revalidation SURVIVES it', C.am._revalidate.get(topic)?.state === 'waiting', JSON.stringify(C.am._revalidate.get(topic) || null));
  let asks = 0;
  S.fab.tap = (j) => { if (j.type === 'pubsub:sub' && j.payload?.revalidate) asks++; return j; };
  C.am._catchUpTick(S.fab.clock); await S.fab.settle();
  S.fab.tap = null;
  check('the ask goes out, once, and the nonce-bearing answer settles it: C names W', asks === 1 && !C.am._revalidate.has(topic) && C.am._attach.get(topic).gen.root === idHex(S.wId), JSON.stringify({ asks, root: C.am._attach.get(topic).gen.root.slice(0, 6) }));
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('the reader below recovers ONCE: 1 and 3 once each, one catch-up started and completed', of(x1) === 1 && of(x3) === 1 && R.am._catchUpStats.started === 1 && R.am._catchUpStats.completed === 1, JSON.stringify({ n1: of(x1), n3: of(x3), stats: R.am._catchUpStats }));
}

{ // rule 3 is a BEST-EFFORT push: one frame, once. Its loss is covered by the reader's next RENEWAL (r22), not by the push.
  console.log('\n— the one frame that names the confirmed generation is lost');
  const { S, topic, C, R, of, x1, x3 } = await relayOnlyScene('reader-catch-up-push-lost');
  let dropped = 0;
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.meta?.targetId === R.id && !j.payload?.attach && (j.payload?.msgs || []).length === 0) { dropped++; return null; } return j; };
  C.am._catchUpTick(S.fab.clock); await S.fab.settle();
  S.fab.tap = null;
  check('(setup) C revalidated and names W; the ONE frame it sent R was lost', C.am._attach.get(topic).gen.root === idHex(S.wId) && dropped === 1, String(dropped));
  // ticks alone, with NO renewal and no frame: nothing can tell R
  for (let i = 0; i < 6; i++) { S.fab.clock += CATCHUP_RETRY_MS; R.am._catchUpTick(S.fab.clock); await S.fab.settle(); }
  check('the push is NOT re-sent: with no renewal and no frame, R is not told, however long it waits', !R.am._catchUp.has(topic) && R.am._catchUpStats.started === 0 && of(x1) === 0 && of(x3) === 0, JSON.stringify({ started: R.am._catchUpStats.started, n1: of(x1) }));
  // R's next ordinary renewal is what recovers it (r22): bounded by the renewal interval
  await R.am._sendSubscribe(topic); await S.fab.settle();
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('R\'s next RENEWAL recovers it, on a quiet topic: 1 and 3 once each, one catch-up', of(x1) === 1 && of(x3) === 1 && R.am._catchUpStats.started === 1 && R.am._catchUpStats.completed === 1, JSON.stringify({ n1: of(x1), n3: of(x3), stats: R.am._catchUpStats }));
}

// ── r22 (Aster 253ce050): RECOVERY ON RENEWAL ─────────────────────────

{ // the push is lost AND the first renewal's answer is lost, on a quiet topic
  console.log('\n— recovery on renewal: lost push, lost first answer, quiet topic');
  const { S, topic, C, R, rows, of, x1, x2, x3 } = await relayOnlyScene('reader-catch-up-renewal');
  let pushDropped = 0;
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.meta?.targetId === R.id && !j.payload?.attach && (j.payload?.msgs || []).length === 0) { pushDropped++; return null; } return j; };
  C.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('(setup) C names W; the one push to R was lost; R is not told', C.am._attach.get(topic).gen.root === idHex(S.wId) && pushDropped === 1 && !R.am._catchUp.has(topic) && R.am._attach.get(topic).gen.root !== idHex(S.wId));
  const pubs = S.frames('pubsub:pub').length;
  // FIRST renewal: R reports the generation it last confirmed; the answer is LOST
  const subs = []; let answerDropped = 0;
  S.fab.tap = (j) => {
    if (j.type === 'pubsub:sub' && j.payload?.subscriberId === idHex(R.id)) subs.push(j.payload);
    if (j.type === 'pubsub:deliver' && j.meta?.targetId === R.id && j.payload?.attach && answerDropped === 0) { answerDropped++; return null; }
    return j;
  };
  await R.am._sendSubscribe(topic); await S.fab.settle();
  check('R\'s renewal REPORTS the root it last confirmed (L)', subs.length === 1 && subs[0].genSeen === idHex(S.lId), JSON.stringify(subs.map((p) => String(p.genSeen).slice(0, 6))));
  check('C answered the mismatch; that answer was lost; R still is not told', answerDropped === 1 && !R.am._catchUp.has(topic) && of(x1) === 0);
  // SECOND renewal: answered with the current generation and R's nonce
  const answers = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.meta?.targetId === R.id) answers.push({ attach: j.payload.attach, root: j.payload.gen?.root, n: (j.payload.msgs || []).length, snap: !!j.payload.snap }); if (j.type === 'pubsub:sub' && j.payload?.subscriberId === idHex(R.id)) subs.push(j.payload); return j; };
  await R.am._sendSubscribe(topic); await S.fab.settle();
  const nonce2 = subs[1]?.attach;
  check('the SECOND renewal is answered: the current generation, R\'s own nonce, no rows', answers.length === 1 && answers[0].root === idHex(S.wId) && answers[0].attach === nonce2 && typeof nonce2 === 'string' && answers[0].n === 0, JSON.stringify(answers));
  check('R\'s attachment names W by that nonce-bearing answer, and ONE catch-up opened', R.am._attach.get(topic).gen.root === idHex(S.wId) && R.am._catchUpStats.started === 1 && !!R.am._catchUp.get(topic));
  R.am._catchUpTick(S.fab.clock); await S.fab.settle();
  check('one catch-up: 1 and 3 once each, 2 not again, completed 1', of(x1) === 1 && of(x3) === 1 && of(x2) === 1 && R.am._catchUpStats.completed === 1 && R.am._catchUpStats.started === 1 && rows.length === 3, JSON.stringify({ rows: rows.length, stats: R.am._catchUpStats }));
  // ONCE CURRENT: renewals report W, and are not answered
  answers.length = 0; const n0 = subs.length;
  for (let i = 0; i < 3; i++) { await R.am._sendSubscribe(topic); await S.fab.settle(); }
  check('once current: three more renewals report W and get NO reply; no row repeats', subs.length === n0 + 3 && subs.slice(n0).every((p) => p.genSeen === idHex(S.wId)) && answers.length === 0 && rows.length === 3, JSON.stringify({ answers: answers.length, seen: subs.slice(n0).map((p) => String(p.genSeen).slice(0, 6)) }));
  check('and the topic stayed quiet throughout: no publish frame after the merge', S.frames('pubsub:pub').length === pubs);
  S.fab.tap = null;
}

{ // a renewal that reports the CURRENT generation costs nothing, at the root too
  console.log('\n— a renewal that is current');
  const { S, R, topic, tick } = await scene('reader-catch-up-renewal-current');
  await tick();                                                                         // caught up under W
  const replies = []; const subs = [];
  S.fab.tap = (j) => { if (j.type === 'pubsub:deliver' && j.meta?.targetId === R.id) replies.push(j.payload); if (j.type === 'pubsub:sub' && j.payload?.subscriberId === idHex(R.id)) subs.push(j.payload); return j; };
  for (let i = 0; i < 3; i++) { await R.am._sendSubscribe(topic); await S.fab.settle(); }
  S.fab.tap = null;
  check('three renewals at the root, each reporting W: no reply at all', subs.length === 3 && subs.every((p) => p.genSeen === idHex(S.wId)) && replies.length === 0, JSON.stringify({ replies: replies.length }));
}

console.log(`\nfence_reader_catch_up: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
