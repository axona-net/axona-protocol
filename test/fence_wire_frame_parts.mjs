#!/usr/bin/env node
// fence_wire_frame_parts — 4.164.0 (David 2026-12-08: every node-to-node
// message under the 64 KiB frame; the kernel cuts the caches it transfers).
//
// Before 4.164.0 a role's whole cache and every live tombstone left as ONE
// frame (syncEngine._syncPush), and the relay's WebRTC library refuses a send
// over 262,144 bytes. This fence holds a topic whose cache is about 330 KB and
// pins that it is replicated, handed off, pulled and replayed in frames that
// are each at or under WIRE_FRAME_CEILING, and that nothing is lost by the cut.
//
//   A. THE PACKER. Deletions first, bodies after, order kept; an entry larger
//      than the budget rides alone; an empty push is one empty part. The fast
//      byte counter equals the exact one on hostile strings.
//   B. REPLICATE. Real peers on the sim network. Every REPLICATE frame sent is
//      at or under the ceiling. A cut push names its parts; the subscriber list
//      and the leases ride part 1 only; the union of one push's parts is the
//      root's cache; the backup ends holding every message.
//   C. THE RESULT of a cut push is consumed only if every part was, and the
//      parts go out in order, each after the one before it answered.
//   D. HANDOFF. A cut handoff to an heir: every frame under the ceiling, the
//      heir holds every message, and the leaver marks the topic acked only
//      when EVERY part of that transfer was acknowledged. An ack that names no
//      part, another transfer, or fewer held than sent credits nothing.
//   E. THE ANSWER TO A PULL and THE REPLAY to a new subscriber are cut too, and
//      the subscriber receives every message.
//   F. A push that fits one frame is the frame it always was: no part fields.
//
// NOT pinned here, and NOT cut in 4.164.0: the merge export (mergeMachine),
// whose frame size is frozen into MERGE_TIMING_VERSION.
//
// Run: node test/fence_wire_frame_parts.mjs
import { AxonaPeer, AxonaDomain, NeuronNode, AxonaManager, Synapse,
         SimNetwork, simTransport, createNodeIdentity, createAuthorIdentity, clz264 }
  from '../src/index.js';
import { readDispatchCapability } from '../src/registry/index.js';
import { sealTestDht } from './lib/testCapability.mjs';
import { encode, utf8Bytes, wireBodyBytes, wireStringBytes, wireEntryBytes, packWireParts, WIRE_BODY_MAX,
         WIRE_FRAME_CEILING, WIRE_FRAME_TARGET } from '../src/transport/wire.js';
import { idHex, idBig, lc } from '../src/pubsub/ids.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait  = (ms) => new Promise(r => setTimeout(r, ms));
const REGION = { lat: 38, lng: -77 };
const frames = [];
let finished = false;
const keepAlive = setInterval(() => {}, 1000);
process.on('exit', (code) => { if (!finished && code === 0) { console.log('  ✗ the fence ended before its last section'); process.exitCode = 1; } });

async function makePeer(network) {
  const id = await createNodeIdentity(REGION);
  const transport = simTransport({ network, identity: id, heartbeatMs: 0 });
  await transport.start(id.id);
  const origSend = transport.send.bind(transport);
  transport.send = (to, type, body, ...rest) => {
    let bytes = -1;
    try { bytes = utf8Bytes(encode({ k: 'req', id: 'ffffffffffffffff', type, body })); } catch { /* -1 */ }
    frames.push({ at: frames.length, type, inner: body && typeof body === 'object' ? body.type : undefined, bytes, payload: body && body.payload, from: id.id });
    return origSend(to, type, body, ...rest);
  };
  const node = new NeuronNode({ id: BigInt('0x' + id.id), lat: REGION.lat, lng: REGION.lng });
  node.transport = transport;
  const peer = new AxonaPeer({ domain: new AxonaDomain({ k: 20 }), node, nodeIdentity: id, transport });
  await peer.start();
  const dht = {
    getSelfId:       () => peer.getNodeId(),
    findKClosest:    (...a) => peer.findKClosest(...a),
    verdictsSupported: true,
    routeMessage:    (...a) => peer.routeMessage(...a),
    sendDirect:      async (pid, t, p) => {
      if (pid === peer.getNodeId()) { const h = peer._directHandlers?.get(t); if (!h) return false; await h(p, { fromId: peer.getNodeId(), type: t }); return true; }
      return peer.sendDirect(pid, t, p);
    },
    onRoutedMessage: (t, h) => readDispatchCapability(peer).routed(t, h),
    onDirectMessage: (t, h) => peer.onDirectMessage(t, h),
  };
  peer._axonaManager = new AxonaManager({ dht: sealTestDht(dht) });
  return { peer, id, mgr: peer._axonaManager, big: BigInt('0x' + id.id) };
}
function admit(localPeer, remoteHex) {
  const rb = BigInt('0x' + remoteHex);
  const syn = new Synapse({ peerId: rb, latencyMs: 1, stratum: clz264(localPeer._node.id ^ rb) });
  syn.weight = 0.5; syn.inertia = 0; syn._addedBy = 'test';
  localPeer._node.synaptome.set(rb, syn);
}
const of = (inner) => frames.filter((f) => f.type === 'route_msg' && f.inner === inner);
const maxBytes = (list) => Math.max(0, ...list.map((f) => f.bytes));

async function main() {
  console.log('fence_wire_frame_parts — a cache is transferred in frames under the ceiling');

  console.log('\n── A. the packer ──');
  {
    const big = { json: 'x'.repeat(5000) }, small = (i) => ({ json: 's' + i });
    const p = packWireParts([small(1), small(2), big, small(3)], [{ msgId: 'd1' }, { msgId: 'd2' }], 200, 200);
    const flat = p.flatMap((x) => [...x.dels.map((d) => 'D' + d.msgId), ...x.msgs.map((m) => m.json.slice(0, 2))]);
    check('deletions first, then bodies, order kept across parts', flat.join(',') === 'Dd1,Dd2,s1,s2,xx,s3', flat.join(','));
    check('an entry larger than the budget rides alone', p.some((x) => x.msgs.length === 1 && x.dels.length === 0 && x.msgs[0] === big));
    check('nothing is dropped', p.reduce((n, x) => n + x.msgs.length + x.dels.length, 0) === 6);
    const e = packWireParts([], [], 100, 100);
    check('an empty push is one empty part', e.length === 1 && e[0].msgs.length === 0 && e[0].dels.length === 0);
    check('part 1 uses its own budget, later parts theirs', packWireParts([small(1), small(2), small(3), small(4)], [], 30, 1000).map((x) => x.msgs.length).join(',') === '1,3');
    let bad = 0; const alpha = ['a', '"', '\\', '\n', '\t', '\u0001', '\u007f', 'é', '好', '😀', '\ud800', '\udc00', ' ', ' '];
    let seed = 12345; const rnd = () => (seed = (seed * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff;
    for (let t = 0; t < 5000; t++) { let s = ''; const L = Math.floor(rnd() * 40); for (let i = 0; i < L; i++) s += alpha[Math.floor(rnd() * alpha.length)]; if (wireStringBytes(s) !== wireBodyBytes(s)) bad++; }
    check('the fast byte counter equals the exact one on 5,000 hostile strings', bad === 0, `mismatches ${bad}`);
    const ent = { json: '{"a":"好\\"x"}', publishTs: 1796697377815, msgId: 'a'.repeat(64), seq: 3 };
    const exact = utf8Bytes(JSON.stringify(ent)) + 1;
    check('an entry\'s cost is never read low, and at most 4 bytes high', wireEntryBytes(ent) >= exact && wireEntryBytes(ent) <= exact + 4, `${wireEntryBytes(ent)} vs ${exact}`);
  }

  console.log('\n── B. REPLICATE, real peers ──');
  const net = new SimNetwork();
  const P = [await makePeer(net), await makePeer(net), await makePeer(net)];
  for (const x of P) for (const y of P) if (x !== y) { try { await x.peer._transport.openConnection(y.id.id); } catch { /* open */ } admit(x.peer, y.id.id); }
  await wait(60);
  const author = await createAuthorIdentity();
  const topic = { region: 'useast', name: 'wf-parts' };
  const pubber = P[0];
  const ids = [];
  const BIG = 14, SMALL = 40;
  for (let i = 0; i < BIG; i++) { ids.push(await pubber.peer.pub(topic, `big-${i}-` + 'x'.repeat(20000), { signWith: author })); await wait(25); }
  for (let i = 0; i < SMALL; i++) { ids.push(await pubber.peer.pub(topic, `small-${i}`, { signWith: author })); await wait(8); }
  await wait(900);
  const holder = (pred) => P.find((x) => [...x.mgr.axonRoles.values()].some(pred));
  const roleOf = (x) => [...x.mgr.axonRoles.values()].find((r) => r.cache.length >= BIG);
  const rootRec = P.find((x) => { const r = roleOf(x); return r && r.isRoot; });
  check('one peer roots the topic and holds all 54 messages', !!rootRec && roleOf(rootRec).cache.length === BIG + SMALL, rootRec ? String(roleOf(rootRec).cache.length) : 'no root');
  if (!rootRec) { console.log(`\nResult: ${passed} passed, ${failed + 1} failed`); finished = true; process.exit(1); }
  const role = roleOf(rootRec), topicBig = role.topicId, topicHex = idHex(topicBig);
  const cacheBytes = role.cache.reduce((n, c) => n + wireEntryBytes({ json: c.json, publishTs: c.publishTs, msgId: c.msgId, seq: c.seq }), 0);
  check(`the cache costs ${cacheBytes} bytes on the wire, over the library's 262,144 limit`, cacheBytes > 262144);
  const others = P.filter((x) => x !== rootRec);
  const ALL = [...P];

  // One full push, taken alone, to a named backup.
  frames.length = 0;
  const backup = others[0];
  const res = await rootRec.mgr._syncPush(backup.big, topicBig, role, 'COHORT_REPLICATE', { full: true });
  await wait(300);
  const reps = of('pubsub:replicate').filter((f) => f.from === rootRec.id.id && f.payload.topicId === topicHex);
  check(`the push left as ${reps.length} frames, more than one`, reps.length > 1);
  check(`the largest REPLICATE frame is ${maxBytes(reps)} bytes, at or under ${WIRE_FRAME_CEILING}`, reps.length > 0 && reps.every((f) => f.bytes > 0 && f.bytes <= WIRE_FRAME_CEILING));
  check(`frames of several small messages stay at or under the ${WIRE_FRAME_TARGET}-byte target`, reps.filter((f) => f.payload.msgs.length > 1).every((f) => f.bytes <= WIRE_FRAME_TARGET) && reps.some((f) => f.payload.msgs.length > 1));
  check('every part names its place: part 1..n of n, in the order sent', reps.every((f, i) => f.payload.part === i + 1 && f.payload.of === reps.length));
  const union = new Set(reps.flatMap((f) => f.payload.msgs.map((m) => m.msgId)));
  check('the union of the parts is the root\'s cache', union.size === role.cache.length && role.cache.every((c) => union.has(c.msgId)));
  check('no message rides two parts', reps.reduce((n, f) => n + f.payload.msgs.length, 0) === role.cache.length);
  const lateSubs = reps.slice(1).filter((f) => 'subs' in f.payload || 'metricsRemainingMs' in f.payload || 'standingRemainingMs' in f.payload);
  check('parts 2..n carry no subscriber list and no lease', lateSubs.length === 0, `parts carrying them: ${lateSubs.map((f) => f.payload.part).join(',')}`);
  check('every part carries the sender', reps.every((f) => f.payload.from === rootRec.id.id && f.payload.topicId === topicHex));
  check('the push\'s result is consumed', !!res && res.consumed === true, encode(res));
  const bRole = backup.mgr.axonRoles.get(topicBig);
  check('the backup holds every message', !!bRole && role.cache.every((c) => bRole.cacheIds.has(c.msgId)), bRole ? `${bRole.cache.length} of ${role.cache.length}` : 'no role');

  console.log('\n── C. the result of a cut push, and its order ──');
  {
    const realRoute = rootRec.mgr._route.bind(rootRec.mgr);
    const seen = []; let inFlight = 0, overlap = false;
    rootRec.mgr._route = async (t, type, p) => {
      if (type !== 'pubsub:replicate') return realRoute(t, type, p);
      if (inFlight > 0) overlap = true; inFlight++;
      await wait(5); seen.push(p.part); inFlight--;
      return p.part === 3 ? { consumed: false, error: 'stood-in failure' } : { consumed: true };
    };
    const r = await rootRec.mgr._syncPush(backup.big, topicBig, role, 'COHORT_REPLICATE', { full: true });
    rootRec.mgr._route = realRoute;
    check('a part that is not consumed makes the whole push not consumed', !!r && r.consumed === false);
    check('the parts after the failed one are not sent', seen.join(',') === '1,2,3', seen.join(','));
    check('each part waits for the one before it', overlap === false);
    const realRoute2 = rootRec.mgr._route.bind(rootRec.mgr);
    rootRec.mgr._route = async (t, type, p) => (type !== 'pubsub:replicate' ? realRoute2(t, type, p) : { consumed: true, retained: p.part !== 2 });
    const r2 = await rootRec.mgr._syncPush(backup.big, topicBig, role, 'COHORT_REPLICATE', { full: true, rd: { since: null, hw: 5 } });
    rootRec.mgr._route = realRoute2;
    check('retained is true only if every part answered retained', !!r2 && r2.consumed === true && r2.retained === false, encode(r2));
  }

  console.log('\n── D. HANDOFF in parts ──');
  {
    const heir = await makePeer(net);
    ALL.push(heir);
    for (const x of P) { try { await x.peer._transport.openConnection(heir.id.id); } catch { /* open */ } admit(x.peer, heir.id.id); admit(heir.peer, x.id.id); }
    await wait(60);
    rootRec.mgr._handoffAcked = new Set(); rootRec.mgr._handoffXfer = new Map();
    frames.length = 0;
    await rootRec.mgr._syncPush(heir.big, topicBig, role, 'HANDOFF');
    await wait(500);
    const hs = of('pubsub:handoff').filter((f) => f.from === rootRec.id.id);
    const acks = of('pubsub:handoffack').filter((f) => f.from === heir.id.id);
    check(`the handoff left as ${hs.length} frames, the largest ${maxBytes(hs)} bytes, at or under ${WIRE_FRAME_CEILING}`, hs.length > 1 && hs.every((f) => f.bytes > 0 && f.bytes <= WIRE_FRAME_CEILING));
    check('every part names one transfer', hs.every((f) => typeof f.payload.xfer === 'string' && f.payload.xfer === hs[0].payload.xfer && f.payload.of === hs.length));
    const hRole = heir.mgr.axonRoles.get(topicBig);
    check('the heir holds every message', !!hRole && role.cache.every((c) => hRole.cacheIds.has(c.msgId)), hRole ? `${hRole.cache.length} of ${role.cache.length}` : 'no role');
    check('the heir acknowledged every part, each as that part', acks.length === hs.length && new Set(acks.map((f) => f.payload.part)).size === hs.length && acks.every((f) => f.payload.xfer === hs[0].payload.xfer));
    check('the leaver holds the topic acked', rootRec.mgr._handoffAcked.has(lc(topicHex)));

    // The ack rule, driven directly. A transfer of 3 parts is out.
    const m = rootRec.mgr, key = lc(topicHex), me = { targetId: m.nodeId };
    const reset = () => { m._handoffAcked = new Set(); m._handoffXfer = new Map([[key, new Map([['aaaaaaaaaaaa', { of: 3, got: new Set() }]])]]); };
    reset(); m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'aaaaaaaaaaaa', part: 1, of: 3 }, me); m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'aaaaaaaaaaaa', part: 2, of: 3 }, me);
    check('two of three parts acknowledged: NOT acked', !m._handoffAcked.has(key));
    m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'aaaaaaaaaaaa', part: 2, of: 3 }, me);
    check('the same part acknowledged twice counts once: NOT acked', !m._handoffAcked.has(key));
    m._onHandoffAck({ topicId: topicHex, held: 4, sent: 5, xfer: 'aaaaaaaaaaaa', part: 3, of: 3 }, me);
    check('the third part acknowledged SHORT (held 4 of 5): NOT acked', !m._handoffAcked.has(key));
    m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'aaaaaaaaaaaa', part: 3, of: 3 }, me);
    check('all three parts acknowledged in full: acked', m._handoffAcked.has(key));
    reset(); for (let i = 0; i < 5; i++) m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5 }, me);
    check('acks that name no part (an heir on an older kernel) credit nothing', !m._handoffAcked.has(key));
    reset(); for (const part of [1, 2, 3]) m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'bbbbbbbbbbbb', part, of: 3 }, me);
    check('acks for another transfer credit nothing', !m._handoffAcked.has(key));
    reset(); m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'aaaaaaaaaaaa', part: 7, of: 3 }, me);
    check('a part number outside the transfer credits nothing', !m._handoffAcked.has(key) && m._handoffXfer.get(key).get('aaaaaaaaaaaa').got.size === 0);
    m._handoffAcked = new Set(); m._handoffXfer = new Map();
    m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5 }, me);
    check('a one-part handoff is acked as before, by an ack that names no part', m._handoffAcked.has(key));
  }

  console.log('\n── E. the answer to a pull, and the replay to a new subscriber ──');
  {
    const out = []; const realEmit = rootRec.mgr._emitReplayUp.bind(rootRec.mgr);
    rootRec.mgr._emitReplayUp = (to, p) => { out.push(p); return Promise.resolve({ consumed: true }); };
    rootRec.mgr._syncAnswerPull({ topicId: topicHex, sinceHw: 0, parentId: others[1].id.id });
    await wait(200);
    rootRec.mgr._emitReplayUp = realEmit;
    const sizes = out.map((p) => utf8Bytes(encode({ k: 'req', id: 'ffffffffffffffff', type: 'route_msg', body: { type: 'pubsub:replayup', payload: p, targetId: others[1].id.id, hops: 1, originId: rootRec.id.id, path: [rootRec.id.id] } })));
    check(`the answer to a pull left as ${out.length} frames, the largest ${Math.max(0, ...sizes)} bytes`, out.length > 1 && sizes.every((b) => b <= WIRE_FRAME_CEILING));
    check('its parts together carry the whole cache, once', out.reduce((n, p) => n + p.msgs.length, 0) === role.cache.length && new Set(out.flatMap((p) => p.msgs.map((x) => x.msgId))).size === role.cache.length);

    const late = await makePeer(net);
    ALL.push(late);
    for (const x of P) { try { await x.peer._transport.openConnection(late.id.id); } catch { /* open */ } admit(x.peer, late.id.id); admit(late.peer, x.id.id); }
    await wait(60);
    frames.length = 0;
    const got = new Set();
    await late.peer.sub(topic, (e) => { if (e && 'message' in e) got.add(e.msgId); }, { since: 'all' });
    await wait(1200);
    // Which path carries the history depends on the ids drawn: if the newcomer
    // is not the closest node it is REPLAYED to (DELIVER); if it is, it roots the
    // topic and PULLS the history up (REPLAYUP). Both are cut; either is measured.
    const dl = [...of('pubsub:deliver'), ...of('pubsub:replayup')].filter((f) => Array.isArray(f.payload.msgs) && f.payload.msgs.length > 0);
    if (!dl.length) console.log('    (frame kinds seen during the replay: ' + [...new Set(frames.map((f) => `${f.type}/${f.inner ?? '-'}`))].join(', ') + ')');
    check(`a subscriber asking for all history received all ${ids.length} messages`, ids.every((id) => got.has(id)), `${got.size} of ${ids.length}`);
    check(`the history reached it in ${dl.length} frames (${[...new Set(dl.map((f) => f.inner))].join(', ')}), the largest ${maxBytes(dl)} bytes, at or under ${WIRE_FRAME_CEILING}`, dl.length > 1 && dl.every((f) => f.bytes > 0 && f.bytes <= WIRE_FRAME_CEILING));
  }

  console.log('\n── F. a push that fits one frame is unchanged ──');
  {
    const t2 = { region: 'useast', name: 'wf-parts-small' };
    for (let i = 0; i < 5; i++) { await pubber.peer.pub(t2, `m${i}`, { signWith: author }); await wait(10); }
    await wait(400);
    const rr = ALL.find((x) => [...x.mgr.axonRoles.values()].some((r) => r.isRoot && r.cache.length === 5));
    const r5 = rr && [...rr.mgr.axonRoles.values()].find((r) => r.isRoot && r.cache.length === 5);
    check('a second, small topic has a root', !!r5);
    if (r5) {
      frames.length = 0;
      await rr.mgr._syncPush(ALL.find((x) => x !== rr).big, r5.topicId, r5, 'COHORT_REPLICATE', { full: true });
      await wait(100);
      const one = of('pubsub:replicate').filter((f) => f.from === rr.id.id && f.payload.topicId === idHex(r5.topicId));
      check('it leaves as one frame with no part, of or xfer field', one.length === 1 && !('part' in one[0].payload) && !('of' in one[0].payload) && !('xfer' in one[0].payload));
      check('and that frame still carries all five messages', one.length === 1 && one[0].payload.msgs.length === 5);
    }
  }

  console.log('\n── G. Orion d44026ba: WF-1 to WF-4 ──');
  {
    // WF-1. Part 1 carries the first-only fields. A first entry the ceiling
    // cannot hold beside them starts part 2.
    const giant = { json: 'x'.repeat(40000) }, mid = { json: 'x'.repeat(9000) };
    const g1 = packWireParts([giant], [], 8192, 28000, undefined, 33000);
    check('WF-1 packer: a first entry over what the ceiling leaves part 1 starts part 2; part 1 is empty', g1.length === 2 && g1[0].msgs.length === 0 && g1[0].dels.length === 0 && g1[1].msgs[0] === giant);
    check('WF-1 packer: with no first-only bound the entry rides part 1, as before', packWireParts([giant], [], 8192, 28000).length === 1);
    check('WF-1 packer: an entry over the soft budget and under the ceiling stays in part 1', packWireParts([mid], [], 8192, 28000, undefined, 33000).length === 1);
    const m = rootRec.mgr, realRoute = m._route.bind(m), savedSubs = m._replicateSubs;
    const subsMap = new Map(); for (let i = 0; i < 256; i++) subsMap.set('89' + i.toString(16).padStart(64, '0'), { since: 1796697377815 });
    const fat = { ...role, isRoot: true, subscribers: subsMap, children: new Set(), tombstones: new Map(),
      cache: [{ json: 'y'.repeat(60000), publishTs: 1796697377815, msgId: 'f'.repeat(64), seq: 1 }] };
    const sent = [];
    m._replicateSubs = true;
    m._route = async (t, type, p) => { if (type !== 'pubsub:replicate') return realRoute(t, type, p); sent.push(p); return { consumed: true }; };
    await m._syncPush(backup.big, topicBig, fat, 'COHORT_REPLICATE', { full: true });
    m._route = realRoute; m._replicateSubs = savedSubs;
    const bodies = sent.map((p) => wireBodyBytes(p));
    check(`WF-1 push: 256 subscribers and one 60,000-byte message leave as 2 parts, bodies ${bodies.join(' and ')} bytes, each at or under ${WIRE_BODY_MAX}`,
      sent.length === 2 && bodies.every((b) => b <= WIRE_BODY_MAX), `${sent.length} parts, bodies ${bodies.join(',')}`);
    check('WF-1 push: part 1 carries the 256 subscribers and no message; part 2 carries the message and no subscribers',
      sent.length === 2 && Array.isArray(sent[0].subs) && sent[0].subs.length === 256 && sent[0].msgs.length === 0 && sent[1].msgs.length === 1 && !('subs' in sent[1]), sent.map((p) => `subs ${Array.isArray(p.subs) ? p.subs.length : '-'} msgs ${p.msgs.length} part ${p.part}/${p.of}`).join(' | '));

    // WF-2. One entry per transfer; a newly acked part is progress.
    const key = lc(topicHex), me = { targetId: m.nodeId };
    m._handoffAcked = new Set(); m._handoffPartProgress = 0;
    m._handoffXfer = new Map([[key, new Map([['aaaaaaaaaaaa', { of: 2, got: new Set() }], ['bbbbbbbbbbbb', { of: 2, got: new Set() }]])]]);
    m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'aaaaaaaaaaaa', part: 1, of: 2 }, me);
    m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'aaaaaaaaaaaa', part: 1, of: 2 }, me);
    check('WF-2 a newly acked part counts as progress once', m._handoffPartProgress === 1 && !m._handoffAcked.has(key));
    m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'bbbbbbbbbbbb', part: 1, of: 2 }, me);
    m._onHandoffAck({ topicId: topicHex, held: 5, sent: 5, xfer: 'aaaaaaaaaaaa', part: 2, of: 2 }, me);
    check('WF-2 the earlier of two overlapping transfers still completes the topic', m._handoffAcked.has(key) && m._handoffPartProgress === 3);
    m._handoffAcked = new Set(); m._handoffXfer = new Map();
    const hx = [];
    m._route = async (t, type, p) => { if (type !== 'pubsub:handoff') return realRoute(t, type, p); hx.push(p.xfer); return { consumed: false }; };
    await m._syncPush(backup.big, topicBig, role, 'HANDOFF'); await m._syncPush(backup.big, topicBig, role, 'HANDOFF');
    m._route = realRoute;
    const xs = m._handoffXfer.get(key);
    check('WF-2 a second round adds a transfer and keeps the first', xs instanceof Map && xs.size === 2 && xs.has(hx[0]) && xs.has(hx[1]) && hx[0] !== hx[1]);
    m._handoffXfer = new Map(); m._handoffAcked = new Set();

    // WF-3. A cut full push stands the chain on its last part only.
    const bm = backup.mgr, bRoleG = bm.axonRoles.get(topicBig), from = rootRec.id.id;
    const fullPart = (part, ofN, hw = 100) => bm._replicaRetained({ topicId: topicHex, msgs: [], dels: [], rd: { since: null, hw }, part, of: ofN }, from, 'inline');
    const delta = (since, hw) => bm._replicaRetained({ topicId: topicHex, msgs: [], dels: [], rd: { since, hw } }, from, 'inline');
    bRoleG.replicaChain = { from, hw: 50 }; bRoleG.replicaStage = null;
    const p1 = fullPart(1, 4);
    check('WF-3 part 1 of 4 is retained and stands NO chain', p1 === true && bRoleG.replicaChain === null);
    check('WF-3 a delta that arrives after part 1 is not credited', delta(100, 101) === false && bRoleG.replicaChain === null);
    const p2 = fullPart(2, 4), p4 = fullPart(4, 4);
    check('WF-3 a part out of order (3 lost) is refused and no chain stands', p2 === true && p4 === false && bRoleG.replicaChain === null && bRoleG.replicaStage === null);
    const seq = [fullPart(1, 4), fullPart(2, 4), fullPart(3, 4)];
    const mid3 = bRoleG.replicaChain;
    const last = fullPart(4, 4);
    check('WF-3 parts 1 to 4 in order stand the chain at the last part and not before', seq.every((x) => x === true) && mid3 === null && last === true && bRoleG.replicaChain && bRoleG.replicaChain.hw === 100 && bRoleG.replicaChain.from === from);
    check('WF-3 a delta from that mark is then credited', delta(100, 101) === true && bRoleG.replicaChain.hw === 101);
    fullPart(1, 4, 200);
    check('WF-3 a part of another push (another mark) is refused', fullPart(2, 4, 300) === false && bRoleG.replicaStage === null);
    check('WF-3 an uncut full push stands the chain at once, as before', bm._replicaRetained({ topicId: topicHex, msgs: [], dels: [], rd: { since: null, hw: 7 } }, from, 'inline') === true && bRoleG.replicaChain.hw === 7);
    bRoleG.replicaChain = null; bRoleG.replicaStage = null;

    // WF-4. One cut full replicate at a time per (topic, target).
    let firsts = 0, inFlight = 0, overlap = false; const coalescedBefore = m._pushCoalesced ?? 0;
    m._route = async (t, type, p) => {
      if (type !== 'pubsub:replicate') return realRoute(t, type, p);
      const mine = t === backup.big;
      if (mine && p.part === 1) { firsts++; if (inFlight > 0) overlap = true; inFlight++; }
      await wait(4);
      if (mine && p.part === p.of) inFlight--;
      return { consumed: true, retained: true };
    };
    const three = [0, 1, 2].map(() => m._syncPush(backup.big, topicBig, role, 'COHORT_REPLICATE', { full: true, rd: { since: null, hw: 9 } }));
    const other = m._syncPush(others[1].big, topicBig, role, 'COHORT_REPLICATE', { full: true });
    const rs = await Promise.all(three); await other;
    m._route = realRoute;
    check('WF-4 three full pushes to one backup send the cache twice, one after the other: the first, then ONE rerun', firsts === 2 && overlap === false, `part-1 frames to that backup ${firsts}, overlap ${overlap}`);
    check('WF-4 a push to another backup at the same time is not held back', (await other)?.consumed === true);
    check('WF-4 every caller gets an answer, and nothing is left marked active', rs.every((r) => r && r.consumed === true && r.retained === true) && m._pushActive.size === 0 && (m._pushCoalesced ?? 0) - coalescedBefore === 2, `${encode(rs)} active ${m._pushActive.size} coalesced ${(m._pushCoalesced ?? 0) - coalescedBefore}`);
  }

  console.log('\n── H. WF-2: the whole leave handoff, slow parts (last: it uses the root up) ──');
  {
    const m = rootRec.mgr, key = lc(topicHex), realRoute = m._route.bind(m);
    // Each HANDOFF part takes 60 ms: the transfer outlasts the 700 ms base window.
    const xfers = new Map();
    m._route = async (t, type, p) => {
      if (type !== 'pubsub:handoff' || p.topicId !== topicHex) return realRoute(t, type, p);
      await wait(60);
      const r = await realRoute(t, type, p);
      xfers.set(p.xfer, (xfers.get(p.xfer) ?? 0) + 1);
      return r;
    };
    const t0 = Date.now();
    await m.pubsubLeaveHandoff();
    const ms = Date.now() - t0;
    const sentOf = [...xfers.values()];
    check(`a handoff of slow parts (${ms} ms, over the 700 ms base window) ends acked`, ms > 700 && m._handoffAcked.has(key), `ms ${ms} acked ${m._handoffAcked.has(key)}`);
    check('it took ONE transfer: acked parts kept the round open, no second round started', xfers.size === 1, `transfers ${xfers.size}, parts sent ${sentOf.join(',')}`);
    // No heir ever acks: every round stalls and the fallback sends the last copy.
    const out = new Map(); let ofN = 0;
    m._route = async (t, type, p) => {
      if (type !== 'pubsub:handoff' || p.topicId !== topicHex) return realRoute(t, type, p);
      if (!out.has(p.xfer)) out.set(p.xfer, 0);               // the transfer has STARTED
      await wait(30); ofN = p.of; out.set(p.xfer, out.get(p.xfer) + 1);
      return { consumed: true };
    };
    await m.pubsubLeaveHandoff();
    const atReturn = [...out.values()];                        // read before anything else runs
    m._route = realRoute;
    check(`with no ack at all, every transfer started (${atReturn.length}, the fallback's last) had left whole when the handoff returned: ${atReturn.join(',')} of ${ofN} parts`, ofN > 1 && atReturn.length > 1 && atReturn.every((c) => c === ofN) && !m._handoffAcked.has(key));
  }

  const all = new Map();
  for (const f of frames) { const k = `${f.type}/${f.inner ?? '-'}`; if ((all.get(k) ?? 0) < f.bytes) all.set(k, f.bytes); }
  console.log(`\nResult: ${passed} passed, ${failed} failed`);
  finished = true; clearInterval(keepAlive);
  process.exit(failed === 0 ? 0 : 1);
}
main().catch(e => { console.error('fence threw:', e); finished = true; process.exit(2); });
