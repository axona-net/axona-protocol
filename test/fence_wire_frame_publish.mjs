#!/usr/bin/env node
// fence_wire_frame_publish — 4.164.0 (David 2026-12-08: "the full package is
// always under a hard limit of 64K"; the frame on the wire is the unit).
//
// What it pins:
//   A. THE MEASURE. Bytes are UTF-8 bytes of the body as it sits inside a
//      frame: 20,000 three-byte characters are 60,000 bytes plus two quotes,
//      and a quote costs two.
//   B. THE CHECK IN peer.pub. The largest body the check admits publishes; one
//      byte more is refused with PUBLISH_PAYLOAD_TOO_LARGE. Shown for plain
//      text, for quote-heavy text and for three-byte text. Each of the three
//      would have been judged wrongly by the pre-4.164.0 check (`json.length`
//      against 15 KiB): it refused all three sizes though each fits a 64 KiB
//      frame, and it measured the last two before their real cost.
//   C. THE REAL FRAMES. Three real peers on the sim network. The publisher
//      sends the largest admitted body of each kind; a subscriber receives it.
//      EVERY frame any peer hands its transport is serialized the way the web
//      transport serializes it and measured. The PUB frame and the DELIVER
//      frame that carry the message are each at or under WIRE_FRAME_CEILING.
//      This is what says WIRE_FRAME_RESERVE is enough; it fails if a routed
//      header or a payload field outgrows the reserve.
//   D. An app's own maxPublishBytes still tightens, and cannot loosen.
//
// What it does NOT pin: REPLICATE, HANDOFF, replay batches and merge export.
// They carry a whole cache in one frame and are not cut to the ceiling in
// 4.164.0. Section C REPORTS the largest frame of every type it saw so the
// next change starts from a number; it asserts only PUB and single DELIVER.
//
// Run: node test/fence_wire_frame_publish.mjs
import { AxonaPeer, AxonaDomain, NeuronNode, AxonaManager, Synapse,
         SimNetwork, simTransport, createNodeIdentity, createAuthorIdentity, clz264, ANONYMOUS }
  from '../src/index.js';
import { readDispatchCapability } from '../src/registry/index.js';
import { sealTestDht } from './lib/testCapability.mjs';
import { PublishError, ErrorCodes } from '../src/errors.js';
import { encode, utf8Bytes, wireBodyBytes, WIRE_FRAME_CEILING, WIRE_FRAME_RESERVE, WIRE_BODY_MAX } from '../src/transport/wire.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait  = (ms) => new Promise(r => setTimeout(r, ms));
const REGION = { lat: 38, lng: -77 };
const frames = [];                       // { type, inner, bytes, body }

async function makePeer(network, opts = {}) {
  const id = await createNodeIdentity(REGION);
  const transport = simTransport({ network, identity: id, heartbeatMs: 0 });
  await transport.start(id.id);
  // Measure every frame as the web transport would serialize it:
  // webrtc.js sends { k:'req', id, type, body } through mesh.send, which
  // JSON-stringifies with the BigInt replacer. The id is a short counter string.
  const origSend = transport.send.bind(transport);
  transport.send = (to, type, body, ...rest) => {
    let bytes = -1;
    try { bytes = utf8Bytes(encode({ k: 'req', id: 'ffffffffffffffff', type, body })); } catch { /* reported as -1 */ }
    frames.push({ type, inner: body && typeof body === 'object' ? body.type : undefined, bytes, body });
    return origSend(to, type, body, ...rest);
  };
  const node = new NeuronNode({ id: BigInt('0x' + id.id), lat: REGION.lat, lng: REGION.lng });
  node.transport = transport;
  const peer = new AxonaPeer({ domain: new AxonaDomain({ k: 20 }), node, nodeIdentity: id, transport, ...opts });
  await peer.start();
  const dht = {
    getSelfId:       () => peer.getNodeId(),
    findKClosest:    (...a) => peer.findKClosest(...a),
    verdictsSupported: true,
    routeMessage:    (...a) => peer.routeMessage(...a),
    sendDirect:      async (pid, t, p) => {
      if (pid === peer.getNodeId()) {
        const h = peer._directHandlers?.get(t); if (!h) return false;
        await h(p, { fromId: peer.getNodeId(), type: t }); return true;
      }
      return peer.sendDirect(pid, t, p);
    },
    onRoutedMessage: (t, h) => readDispatchCapability(peer).routed(t, h),
    onDirectMessage: (t, h) => peer.onDirectMessage(t, h),
  };
  peer._axonaManager = new AxonaManager({ dht: sealTestDht(dht) });
  return { peer, id };
}
function admit(localPeer, remoteHex) {
  const rb = BigInt('0x' + remoteHex);
  const syn = new Synapse({ peerId: rb, latencyMs: 1, stratum: clz264(localPeer._node.id ^ rb) });
  syn.weight = 0.5; syn.inertia = 0; syn._addedBy = 'test';
  localPeer._node.synaptome.set(rb, syn);
}

// The envelope's length depends on the signer, the topic and the message, so
// the largest admitted message is FOUND against the real check, not computed.
// `unit` is the repeated text; returns the largest count of units that publishes.
async function largestAdmitted(peer, topic, unit, signWith) {
  const tryN = async (n) => { try { await peer.pub(topic, unit.repeat(n), { signWith }); return true; } catch (e) { if (e instanceof PublishError && e.code === ErrorCodes.PUBLISH_PAYLOAD_TOO_LARGE) return false; throw e; } };
  let lo = 1, hi = Math.ceil(WIRE_FRAME_CEILING / utf8Bytes(unit)) + 8;
  while (lo < hi) { const mid = (lo + hi + 1) >> 1; (await tryN(mid)) ? (lo = mid) : (hi = mid - 1); }
  return lo;
}

async function main() {
  console.log('fence_wire_frame_publish — the frame on the wire is the publish limit');

  console.log('\n── A. the measure ──');
  check('ceiling is 64 KiB and the reserve leaves the body the rest', WIRE_FRAME_CEILING === 65536 && WIRE_BODY_MAX === WIRE_FRAME_CEILING - WIRE_FRAME_RESERVE && WIRE_FRAME_RESERVE > 0);
  check('20,000 three-byte characters are 60,000 bytes', utf8Bytes('好'.repeat(20000)) === 60000);
  check('a body gains its two quotes', wireBodyBytes('abc') === 5);
  check('a quote inside a body costs two bytes, a backslash two', wireBodyBytes('"') === 4 && wireBodyBytes('\\') === 4);
  check('a four-byte character is counted as four', wireBodyBytes('😀') === 6);

  console.log('\n── B and C. three real peers ──');
  const net = new SimNetwork();
  const A = await makePeer(net), B = await makePeer(net), C = await makePeer(net);
  const all = [A, B, C];
  for (const x of all) for (const y of all) if (x !== y) { try { await x.peer._transport.openConnection(y.id.id); } catch { /* already open */ } admit(x.peer, y.id.id); }
  await wait(60);
  const author = await createAuthorIdentity();
  const KINDS = [
    { name: 'plain text',       unit: 'x',    topic: { region: 'useast', name: 'wf-plain' } },
    { name: 'quote-heavy text', unit: '"\\',  topic: { region: 'useast', name: 'wf-quote' } },
    { name: 'three-byte text',  unit: '好',   topic: { region: 'useast', name: 'wf-cjk' } },
  ];
  const report = new Map();
  for (const k of KINDS) {
    // BOTH other peers subscribe. Whichever of the three is the topic's root, at
    // least one subscriber is not it, so a DELIVER frame must cross a channel.
    const got = [], gotC = [];
    await B.peer.sub(k.topic, (e) => { if (e && 'message' in e) got.push(e); }, { since: 'all' });
    await C.peer.sub(k.topic, (e) => { if (e && 'message' in e) gotC.push(e); }, { since: 'all' });
    await wait(80);
    // Search on a scratch topic of the same name length so the search's own
    // publishes do not fill the topic under test.
    const scratch = { region: 'useast', name: k.topic.name.replace('wf-', 'zz-') };
    const n = await largestAdmitted(A.peer, scratch, k.unit, author);
    const msg = k.unit.repeat(n);
    let refused = null;
    try { await A.peer.pub(k.topic, k.unit.repeat(n + 1), { signWith: author }); } catch (e) { refused = e; }
    check(`${k.name}: one unit past the largest admitted is refused`, refused instanceof PublishError && refused.code === ErrorCodes.PUBLISH_PAYLOAD_TOO_LARGE, String(refused && refused.message));
    check(`${k.name}: the refusal names the body bytes and the frame ceiling`, !!refused && refused.context && refused.context.bodyBytes > WIRE_BODY_MAX && refused.context.frameCeiling === WIRE_FRAME_CEILING);
    frames.length = 0;
    const msgId = await A.peer.pub(k.topic, msg, { signWith: author });
    await wait(400);
    check(`${k.name}: the largest admitted message (${utf8Bytes(msg)} bytes of text) is delivered to both subscribers`, got.some((e) => e.msgId === msgId && e.message === msg) && gotC.some((e) => e.msgId === msgId && e.message === msg));
    // Plain and three-byte text now carry about four times the old 15 KiB. Quote-
    // heavy text does NOT: every quote and backslash is escaped once in the
    // envelope and again in the frame, so it costs four bytes on the wire, and
    // about 15 KB of it already fills a 64 KiB frame. The old check admitted
    // that message by its length; this one admits it by its cost.
    if (k.unit === '"\\') check(`${k.name}: its ${utf8Bytes(msg)} bytes of text cost about four times that on the wire`, utf8Bytes(msg) * 3.9 < WIRE_FRAME_CEILING && utf8Bytes(msg) * 4.4 > WIRE_FRAME_CEILING);
    else check(`${k.name}: it is larger than the pre-4.164.0 limit of 15 KiB`, utf8Bytes(msg) > 15 * 1024);
    const carrying = frames.filter((f) => f.type === 'route_msg' && f.body && f.body.payload && (
      (typeof f.body.payload.json === 'string' && f.body.payload.json.includes(msgId)) ||
      (Array.isArray(f.body.payload.msgs) && f.body.payload.msgs.length === 1 && JSON.stringify(f.body.payload.msgs[0]).includes(msgId))));
    const pubs = carrying.filter((f) => f.inner === 'pubsub:publish' || /pub/i.test(String(f.inner)) && !/deliver/i.test(String(f.inner)));
    const dels = carrying.filter((f) => /deliver/i.test(String(f.inner)));
    check(`${k.name}: a PUB frame carrying it was sent`, pubs.length > 0, `inner types seen: ${[...new Set(frames.map((f) => f.inner))].join(',')}`);
    check(`${k.name}: a DELIVER frame carrying it alone was sent`, dels.length > 0, `inner types seen: ${[...new Set(frames.map((f) => f.inner))].join(',')}`);
    const maxPub = Math.max(0, ...pubs.map((f) => f.bytes)), maxDel = Math.max(0, ...dels.map((f) => f.bytes));
    check(`${k.name}: the PUB frame is ${maxPub} bytes, at or under ${WIRE_FRAME_CEILING}`, pubs.length > 0 && pubs.every((f) => f.bytes > 0 && f.bytes <= WIRE_FRAME_CEILING));
    check(`${k.name}: the DELIVER frame is ${maxDel} bytes, at or under ${WIRE_FRAME_CEILING}`, dels.length > 0 && dels.every((f) => f.bytes > 0 && f.bytes <= WIRE_FRAME_CEILING));
    check(`${k.name}: the frame uses the ceiling (over 60,000 bytes), so the reserve is not idle slack`, Math.max(maxPub, maxDel) > 60000);
    for (const f of frames) { const key = `${f.type}/${f.inner ?? '-'}`; if ((report.get(key) ?? 0) < f.bytes) report.set(key, f.bytes); }
  }

  console.log('\n── C2. the reserve on the longest routed header ──');
  {
    // Section C measured frames on a three-peer network, where a path holds one
    // or two ids. A production frame can carry a path of 16 ids AND a return
    // path of 16 ids (AxonaPeer SIGNAL_RPATH_MAX), a via id and a hop-attempt
    // id. Build that header by hand around the LARGEST body pub admits and
    // measure it for each of the three frames that carry one message alone.
    const id66 = '89' + 'ab'.repeat(32);
    const sixteen = Array.from({ length: 16 }, () => id66);
    const body = 'x'.repeat(8) + '"'.repeat(0);
    const n = await largestAdmitted(A.peer, { region: 'useast', name: 'zz-reserve' }, 'x', author);
    frames.length = 0;
    const mid = await A.peer.pub({ region: 'useast', name: 'wf-reserve' }, 'x'.repeat(n), { signWith: author });
    await wait(300);
    // The envelope as published, wherever it now sits: in a routed PUB frame, or
    // (when the publisher itself roots the topic and nothing is routed) in a
    // cache on one of the three peers.
    let json = frames.find((f) => f.type === 'route_msg' && f.body?.payload?.json?.includes?.(mid))?.body.payload.json ?? null;
    if (!json) for (const x of all) for (const r of x.peer._axonaManager.axonRoles.values()) { const c = r.cache.find((e) => e.msgId === mid); if (c) json = c.json; }
    check('the largest admitted envelope was found', typeof json === 'string' && json.includes(mid));
    check('it sits at the limit: within 8 bytes of WIRE_BODY_MAX', typeof json === 'string' && wireBodyBytes(json) <= WIRE_BODY_MAX && wireBodyBytes(json) > WIRE_BODY_MAX - 8, json ? String(wireBodyBytes(json)) : '');
    if (json) {
      const header = { targetId: id66, hops: 15, originId: id66, path: sixteen, via: id66, rpath: sixteen, hopAttemptId: 'f'.repeat(32) };
      const entry = { json, publishTs: 1796741045276, msgId: mid, seq: 999999 };
      const worst = {
        'PUB':      { type: 'pubsub:pub',      payload: { topicId: id66, via: [id66, id66, id66], json } },
        'DELIVER':  { type: 'pubsub:deliver',  payload: { topicId: id66, from: id66, msgs: [entry], gen: { root: id66, epoch: 999999 }, attach: 'f'.repeat(32) } },
        'REPLAYUP': { type: 'pubsub:replayup', payload: { topicId: id66, msgs: [entry], dels: [], part: 99, of: 99 } },
        'REPLICATE':{ type: 'pubsub:replicate',payload: { topicId: id66, from: id66, msgs: [entry], dels: [], rd: { since: 1796741045276, hw: 1796741045276 }, issuedAt: 1796741045276, gen: { root: id66, epoch: 999999 }, part: 99, of: 99 } },
      };
      for (const [name, b] of Object.entries(worst)) {
        const bytes = utf8Bytes(encode({ k: 'req', id: 'ffffffffffffffff', type: 'route_msg', body: { ...b, ...header } }));
        check(`${name} with two 16-id paths around the largest body is ${bytes} bytes, at or under ${WIRE_FRAME_CEILING}`, bytes <= WIRE_FRAME_CEILING);
      }
    }
    void body;
  }

  console.log('\n── D. an app\'s own cap ──');
  const T = await makePeer(net, { maxPublishBytes: 2000 });
  let e1 = null; try { await T.peer.pub({ region: 'useast', name: 'wf-own' }, 'x'.repeat(4000), { signWith: ANONYMOUS }); } catch (e) { e1 = e; }
  check('maxPublishBytes 2000 refuses a 4,000-character message', e1 instanceof PublishError && e1.code === ErrorCodes.PUBLISH_PAYLOAD_TOO_LARGE);
  const L = await makePeer(net, { maxPublishBytes: 10 * 1024 * 1024 });
  let e2 = null; try { await L.peer.pub({ region: 'useast', name: 'wf-own' }, 'x'.repeat(70000), { signWith: ANONYMOUS }); } catch (e) { e2 = e; }
  check('maxPublishBytes cannot raise the frame limit', e2 instanceof PublishError && e2.code === ErrorCodes.PUBLISH_PAYLOAD_TOO_LARGE && e2.context.frameCeiling === WIRE_FRAME_CEILING);

  console.log('\n── largest frame seen, by type (REPORT; only PUB and single DELIVER are asserted above) ──');
  for (const [k, v] of [...report.entries()].sort((a, b) => b[1] - a[1])) console.log(`    ${String(v).padStart(7)}  ${k}${v > WIRE_FRAME_CEILING ? '   OVER the ceiling' : ''}`);

  console.log('\n── D. one number ──');
  {
    const { MAX_BYTES_CEILING } = await import('../src/registry/types.js');
    const { WIRE_FRAME_CEILING: C } = await import('../src/transport/wire.js');
    check('D1 the registry\'s per-field cap is the wire frame ceiling, 65,536', MAX_BYTES_CEILING === C && C === 65536);
    const src = (await import('node:fs')).readFileSync(new URL('../src/registry/types.js', import.meta.url), 'utf8');
    check('D2 the registry reads the number from the wire and writes no 64 KiB literal of its own', /MAX_BYTES_CEILING = WIRE_FRAME_CEILING;/.test(src) && !/MAX_BYTES_CEILING = (1 << 16|65536|64 \* 1024)/.test(src));
  }

  console.log(`\nResult: ${passed} passed, ${failed} failed`);
  process.exit(failed === 0 ? 0 : 1);
}
main().catch(e => { console.error('fence threw:', e); process.exit(2); });
