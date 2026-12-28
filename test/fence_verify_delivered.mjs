// =====================================================================
// fence_verify_delivered.mjs — a subscriber can verify a signed message it was
// DELIVERED, with no pull.
//
// WHY. An author signs { d, seq, ts, topic, message }. On delivery the kernel
// replaces the row's `ts` and `seq` with the ROOT's stamp, so that every
// subscriber orders a topic the same way (AxonaPeer._dispatchDelivery). The row
// a handler receives therefore no longer matches what was signed, and
// verifyEnvelope(row) answers bad_signature for an authentic message. Through
// 4.176.1 the only way to check authorship was pull(msgId) and verify the
// pulled copy: one round trip per message (David 2026-12-28: "Doing a pull is
// expensive. Why can't a signed message be verified by the receiver?").
//
// THE CHANGE. The row keeps the publisher's two signed values beside the root's:
// `signedTs` and `signedSeq`. verifyDelivered(row) puts them back and verifies.
// `ts` and `seq` on the row are still the root's: ordering does not change.
//
// Real AxonaPeers over the sim transport. Run: node test/fence_verify_delivered.mjs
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
  peer._axonaManager = new AxonaManager({ dht: sealTestDht(dht) });
  return { peer, id };
}
function admit(localPeer, remoteHex) {
  const rb = BigInt('0x' + remoteHex);
  const syn = new Synapse({ peerId: rb, latencyMs: 1, stratum: clz264(localPeer._node.id ^ rb) });
  syn.weight = 0.5; syn.inertia = 0; syn._addedBy = 'test';
  localPeer._node.synaptome.set(rb, syn);
}

async function main() {
  console.log('fence_verify_delivered — a delivered signed row verifies without a pull');
  const verifyDelivered = kernel.verifyDelivered;
  check('the kernel exports verifyDelivered', typeof verifyDelivered === 'function');
  const vd = typeof verifyDelivered === 'function' ? verifyDelivered : async () => ({ ok: false, reason: 'no-export', signed: false });

  const net = new SimNetwork();
  const A = await makePeer(net), B = await makePeer(net);
  const author = await createAuthorIdentity();
  await A.peer._transport.openConnection(B.id.id);
  admit(A.peer, B.id.id); admit(B.peer, A.id.id);
  await wait(50);

  const topic = { region: 'useast', name: 'verify-delivered' };
  const rows = [];
  await B.peer.sub(topic, (row) => rows.push(row), { since: 'all' });
  await wait(80);

  const signedId = await A.peer.pub(topic, { v: 1, text: 'signed by the author' }, { signWith: author });
  await wait(200);
  const row = rows.find((r) => r.msgId === signedId);
  check('the signed message was delivered', !!row);
  if (!row) { console.log(`\nResult: ${passed} passed, ${failed + 1} failed`); process.exit(1); }

  // 1. The defect, stated as it stands: the row as delivered does not verify.
  const asDelivered = await verifyEnvelope(row);
  check('CONTROL: verifyEnvelope(row) on the delivered row is still bad_signature (the root restamped it)',
    asDelivered.ok === false && asDelivered.reason === 'bad_signature', JSON.stringify(asDelivered));

  // 2. The row carries what the author signed, beside the root's stamp.
  check('the row carries signedTs and signedSeq as numbers', typeof row.signedTs === 'number' && typeof row.signedSeq === 'number',
    JSON.stringify({ signedTs: row.signedTs, signedSeq: row.signedSeq }));
  check('row.ts and row.seq are still present (the root\'s stamp)', typeof row.ts === 'number' && typeof row.seq === 'number');

  // 3. verifyDelivered accepts the authentic row.
  const good = await vd(row);
  check('verifyDelivered(row) is { ok: true, signed: true }', good.ok === true && good.signed === true, JSON.stringify(good));
  check('it names the signer', good.signerPubkey === row.signerPubkey && typeof good.signerPubkey === 'string', JSON.stringify(good));
  check('verifyDelivered does not change the row it was given', typeof row.signedTs === 'number' && row.msgId === signedId && (await verifyEnvelope(row)).ok === false);

  // 4. It refuses every change to what was signed.
  const bad = async (label, mutate) => { const c = structuredClone(row); mutate(c); const r = await vd(c); check(`a row with ${label} is refused`, r.ok === false, JSON.stringify(r)); };
  await bad('a changed message',   (c) => { c.message = { v: 1, text: 'forged' }; });
  await bad('a changed signedTs',  (c) => { c.signedTs += 1; });
  await bad('a changed signedSeq', (c) => { c.signedSeq += 1; });
  await bad('another topic',       (c) => { c.topic = { ...c.topic, name: 'another-topic' }; });
  await bad('another signer key',  (c) => { c.signerPubkey = c.signerPubkey.replace(/^./, (h) => (h === 'a' ? 'b' : 'a')); });
  await bad('signedTs removed',    (c) => { delete c.signedTs; });
  { const c = structuredClone(row); delete c.signedTs; const r = await vd(c); check('a row carrying only ONE of the two signed values is named bad_signed_stamp', r.reason === 'bad_signed_stamp', JSON.stringify(r)); }
  { const c = structuredClone(row); c.signedSeq = 'x'; const r = await vd(c); check('a non-number signed value is bad_signed_stamp', r.reason === 'bad_signed_stamp', JSON.stringify(r)); }
  // The root's stamp is NOT under the signature: changing it must not matter.
  { const c = structuredClone(row); c.ts += 5000; c.seq += 7; const r = await vd(c);
    check('a different ROOT stamp does not affect the verdict (it was never signed)', r.ok === true && r.signed === true, JSON.stringify(r)); }

  // 5. An unsigned message: ok, and plainly not signed.
  const unsignedId = await A.peer.pub(topic, { v: 1, text: 'anonymous' }, { signWith: ANONYMOUS });
  await wait(200);
  const urow = rows.find((r) => r.msgId === unsignedId);
  check('the unsigned message was delivered', !!urow);
  if (urow) { const r = await vd(urow); check('verifyDelivered on an unsigned row is { ok: true, signed: false }', r.ok === true && r.signed === false, JSON.stringify(r)); }

  // 6. Rows that are not messages.
  const del = await vd({ msgId: signedId, topic, deleted: true, ts: 1, seq: 1 });
  check('a retraction row is not a message: refused as not_a_message', del.ok === false && del.reason === 'not_a_message', JSON.stringify(del));
  const term = await vd({ topic, terminated: true, generation: null, ts: 1, seq: 1 });
  check('a termination row is refused as not_a_message', term.ok === false && term.reason === 'not_a_message', JSON.stringify(term));
  check('null is refused', (await vd(null)).ok === false);

  // 7. A PULLED copy carries the publisher's own ts and seq already: both verifiers accept it.
  const pulled = await B.peer.pull(signedId, { topic });
  check('pull returned the message', !!pulled && pulled.msgId === signedId);
  if (pulled) {
    check('verifyEnvelope(pulled) is ok and signed', (await verifyEnvelope(pulled)).ok === true);
    const r = await vd(pulled);
    check('verifyDelivered(pulled) is ok and signed too (no signedTs: ts and seq are the publisher\'s)', r.ok === true && r.signed === true, JSON.stringify(r));
    check('the delivered row\'s signedTs and signedSeq equal the pulled copy\'s ts and seq', row.signedTs === pulled.ts && row.signedSeq === pulled.seq,
      JSON.stringify({ signedTs: row.signedTs, pulledTs: pulled.ts, signedSeq: row.signedSeq, pulledSeq: pulled.seq }));
  }

  console.log(`\nResult: ${passed} passed, ${failed} failed`);
  process.exit(failed === 0 ? 0 : 1);
}
main().catch((e) => { console.error('fence threw:', e); process.exit(2); });
