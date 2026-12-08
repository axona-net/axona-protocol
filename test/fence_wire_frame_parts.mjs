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
import { encode, utf8Bytes, wireBodyBytes, wireStringBytes, wireEntryBytes, packWireParts,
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
    const reset = () => { m._handoffAcked = new Set(); m._handoffXfer = new Map([[key, { xfer: 'aaaaaaaaaaaa', of: 3, got: new Set() }]]); };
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
    check('a part number outside the transfer credits nothing', !m._handoffAcked.has(key) && m._handoffXfer.get(key).got.size === 0);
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

  const all = new Map();
  for (const f of frames) { const k = `${f.type}/${f.inner ?? '-'}`; if ((all.get(k) ?? 0) < f.bytes) all.set(k, f.bytes); }
  console.log(`\nResult: ${passed} passed, ${failed} failed`);
  finished = true; clearInterval(keepAlive);
  process.exit(failed === 0 ? 0 : 1);
}
main().catch(e => { console.error('fence threw:', e); finished = true; process.exit(2); });
