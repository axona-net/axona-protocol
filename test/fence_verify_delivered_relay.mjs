// =====================================================================
// fence_verify_delivered_relay.mjs — the publisher pair survives the kernel's
// COPY path: a relay that is itself a subscriber, replaying to itself and to a
// child (Aster a70d0016's reproduction, kept).
//
// fence_verify_delivered.mjs covers two peers. Here five sim peers are fully
// connected with maxDirect 2 and no root replicas, so the delivery tree has a
// relay with a subscriber below it. Every peer subscribes; one signed body is
// published. The relay's row and its child's row are recorded. Both readers'
// local consumption state is cleared and the relay's _replayTo is driven for
// itself and for the child. Each must receive exactly one more row, ok and
// signed, with the same author, msgId, publisherTs, publisherSeq, ts and seq.
// No external network. Run: node test/fence_verify_delivered_relay.mjs
// =====================================================================
import { AxonaPeer, AxonaDomain, NeuronNode, AxonaManager, Synapse,
         SimNetwork, simTransport, createNodeIdentity, createAuthorIdentity, clz264,
         verifyEnvelope, ANONYMOUS } from '../src/index.js';
import * as kernel from '../src/index.js';
import { readDispatchCapability } from '../src/registry/index.js';
import { sealTestDht } from './lib/testCapability.mjs';

let passed = 0, failed = 0;
const check = (label, ok, x = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + x}`); ok ? passed++ : failed++; };
const wait  = (ms) => new Promise(r => setTimeout(r, ms));
const REGION = { lat: 38, lng: -77 };

async function makePeer(network) {
  const id = await createNodeIdentity(REGION);
  const transport = simTransport({ network, identity: id, heartbeatMs: 0 });
  await transport.start(id.id);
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
      if (pid === peer.getNodeId()) {
        const h = peer._directHandlers?.get(t); if (!h) return false;
        await h(p, { fromId: peer.getNodeId(), type: t }); return true;
      }
      return peer.sendDirect(pid, t, p);
    },
    onRoutedMessage: (t, h) => readDispatchCapability(peer).routed(t, h),
    onDirectMessage: (t, h) => peer.onDirectMessage(t, h),
  };
  peer._axonaManager = new AxonaManager({ dht: sealTestDht(dht), maxDirect: 2, rootReplicas: 0 });
  return { peer, id };
}
function admit(localPeer, remoteHex) {
  const rb = BigInt('0x' + remoteHex);
  const syn = new Synapse({ peerId: rb, latencyMs: 1, stratum: clz264(localPeer._node.id ^ rb) });
  syn.weight = 0.5; syn.inertia = 0; syn._addedBy = 'test';
  localPeer._node.synaptome.set(rb, syn);
}

const hexOf = (p) => p.id.id.toLowerCase();

async function main() {
  console.log('fence_verify_delivered_relay — the publisher pair through a subscribed relay and its replay');
  const net = new SimNetwork();
  const P = []; for (let i = 0; i < 5; i++) P.push(await makePeer(net));
  const author = await createAuthorIdentity();
  for (let i = 0; i < P.length; i++) for (let j = i + 1; j < P.length; j++) {
    await P[i].peer._transport.openConnection(P[j].id.id);
    admit(P[i].peer, P[j].id.id); admit(P[j].peer, P[i].id.id);
  }
  await wait(80);
  const topic = { region: 'useast', name: 'verify-delivered-relay' };
  const rows = P.map(() => []);
  for (let i = 0; i < P.length; i++) await P[i].peer.sub(topic, (r) => rows[i].push(r), { since: 'all' });
  await wait(400);
  const id = await P[0].peer.pub(topic, { v: 1, text: 'through a relay' }, { signWith: author });

  // Wait for a subscribed NON-ROOT relay that caches the body and has one of our peers below it.
  let relay = -1, child = -1, role = null, tid = null;
  for (let t = 0; t < 60 && relay < 0; t++) {
    await wait(100);
    for (let i = 0; i < P.length && relay < 0; i++) {
      const am = P[i].peer._axonaManager;
      for (const [k, r] of am.axonRoles) {
        if (r.isRoot || !r.cacheIds.has(id) || !rows[i].some((x) => x.msgId === id)) continue;
        const c = P.findIndex((q, j) => j !== i && r.subscribers.has(hexOf(q)) && rows[j].some((x) => x.msgId === id));
        if (c >= 0) { relay = i; child = c; role = r; tid = k; }
      }
    }
  }
  check('a subscribed non-root relay holds the body and has a subscriber below it', relay >= 0 && child >= 0);
  if (relay < 0) { console.log(`\nResult: ${passed} passed, ${failed} failed`); process.exit(1); }
  check('every one of the five peers received the message once', rows.every((r) => r.filter((x) => x.msgId === id).length === 1), JSON.stringify(rows.map((r) => r.length)));

  const first = { [relay]: rows[relay].find((x) => x.msgId === id), [child]: rows[child].find((x) => x.msgId === id) };
  for (const i of [relay, child]) {
    const v = await kernel.verifyDelivered(first[i]);
    check(`${i === relay ? 'relay' : 'child'}: the live row is ok and signed by the author`, v.ok === true && v.signed === true && v.signerPubkey === author.pubkeyHex, JSON.stringify(v));
  }
  check('relay and child carry the SAME publisher pair and the same root stamp',
    first[relay].publisherTs === first[child].publisherTs && first[relay].publisherSeq === first[child].publisherSeq && first[relay].ts === first[child].ts && first[relay].seq === first[child].seq);

  // Full replay: clear both readers' consumption, then drive the relay's replay for itself and the child.
  const before = { [relay]: rows[relay].length, [child]: rows[child].length };
  P[relay].peer._axonaManager.pubsubResetTopicConsumption(tid);
  P[child].peer._axonaManager.pubsubResetTopicConsumption(tid);
  const ram = P[relay].peer._axonaManager;
  ram._replayTo(role, hexOf(P[relay]), 0, false);
  ram._replayTo(role, hexOf(P[child]), 0, false);
  await wait(400);
  for (const i of [relay, child]) {
    const name = i === relay ? 'relay' : 'child';
    const again = rows[i].slice(before[i]).filter((x) => x.msgId === id);
    check(`${name}: the replay delivered exactly one row`, again.length === 1, String(again.length));
    const r = again[0]; if (!r) continue;
    const v = await kernel.verifyDelivered(r);
    check(`${name}: the replayed row is ok and signed by the author`, v.ok === true && v.signed === true && v.signerPubkey === author.pubkeyHex, JSON.stringify(v));
    const o = first[i];
    check(`${name}: msgId, publisherTs, publisherSeq, ts and seq all match the live row`,
      r.msgId === o.msgId && r.publisherTs === o.publisherTs && r.publisherSeq === o.publisherSeq && r.ts === o.ts && r.seq === o.seq,
      JSON.stringify({ live: [o.publisherTs, o.publisherSeq, o.ts, o.seq], replay: [r.publisherTs, r.publisherSeq, r.ts, r.seq] }));
  }

  console.log(`\nResult: ${passed} passed, ${failed} failed`);
  process.exit(failed === 0 ? 0 : 1);
}
main().catch((e) => { console.error('fence threw:', e); process.exit(2); });
