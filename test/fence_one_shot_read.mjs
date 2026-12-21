#!/usr/bin/env node
// =====================================================================
// fence_one_shot_read.mjs — One-Shot Read v0.2 (axona-docs d4a99b7):
// a pull rides a SUB with `once: true` that reads one message and attaches
// nowhere. Measurement candidate, OFF unless `oneShotRead` is set (David
// 2026-12-21 "Let's do all of these"; Aster e6d66d24, 5a35ac82; Orion
// bfcff7d6, f384ae65).
//
// Two real managers, wired directly: the requester's T.SUB goes to the
// holder's _onSub as the terminus, and the holder's reply comes back to the
// requester's _onDeliver.
//   [A] exact hit at the root: the body comes back; the holder seats no
//       subscriber, stamps no demand, replays no tombstone; the requester
//       holds no role and no subscription.
//   [B] exact miss at the root: a 'not held' answer (envelope null).
//   [C] latest at the root: the newest snapshot.
//   [D] a terminus with no role, eligible: 'not held', and NO root is born.
//   [E] a terminus with no role, outside the topic's region: 'unavailable'.
//   [F] a staged holder does not answer an exact read from its cache.
//   [G] binding: a reply for another topic or another requester leaves the
//       pending read alone; a held body that is not the id asked for, or two
//       bodies, settles it as invalid-response.
//   [H] watch and read back: the requester subscribes to the topic, then
//       reads by one-shot. Its subscription, the holder's subscriber entry and
//       the attachment are unchanged.
//   [I] the option off: the read goes out as T.PULL, as today.
//   [J] a relay that misses an exact id climbs its upstream to the root; a
//       relay that holds it answers on the way; a relay with no upstream
//       answers 'unavailable', never 'not held'.
//
// Mutants (each red): answer before the intercepts at the terminus with no
// role by becoming root → D; a relay's miss answered as 'not held' → J; drop the topic check on the reply → G; let a
// staged role answer → F; route `once` through the ordinary SUB path → A, H.
// Run: node test/fence_one_shot_read.mjs
// =====================================================================
import { AxonaManager } from '../src/pubsub/AxonaManager.js';
import { T } from '../src/pubsub/constants.js';
import { makeRole } from '../src/pubsub/rootClaim.js';
import { buildEnvelope } from '../src/pubsub/envelope.js';
import { deriveTopicIdBig } from '../src/pubsub/post.js';
import { createAuthorIdentity } from '../src/identity/index.js';
import { idHex } from '../src/pubsub/ids.js';
import { sealTestDht } from './lib/testCapability.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
console.log('fence_one_shot_read: a pull that reads once and attaches nowhere');
const keepAlive = setInterval(() => {}, 1000);   // the pull timer is unref'd; a timeout scene must not let the process exit first

const author = await createAuthorIdentity();
const nowRef = { t: 1_700_000_000_000 };
const desc = { region: 'useast', owner: null, name: 'one-shot-fence', write: 'open' };
const TB = await deriveTopicIdBig(desc);
const otherDesc = { region: 'useast', owner: null, name: 'one-shot-other', write: 'open' };
const OB = await deriveTopicIdBig(otherDesc);
const mkDht = (self) => ({ verdictsSupported: true, getSelfId: () => self, onRoutedMessage: () => {}, routeMessage: async () => ({ consumed: true }), neighbors: () => [], bridgeId: () => null });
const body = async (k, ts) => { const env = await buildEnvelope({ topic: desc, message: { k }, seq: k, identity: author, ts }); return { json: JSON.stringify(env), publishTs: ts, msgId: env.msgId, seq: k }; };

/** holder H (root of TB unless noRole), requester Q with oneShotRead on; Q's T.SUB is delivered to H as the terminus. */
function pair({ noRole = false, qOneShot = true } = {}) {
  const H_ID = TB ^ (1n << 10n), Q_ID = TB ^ (1n << 30n);
  const H = new AxonaManager({ dht: sealTestDht(mkDht(H_ID)), now: () => nowRef.t, topicLifetime: false });
  H.nodeId = H_ID; H.setLogSink(() => {});
  const Q = new AxonaManager({ dht: sealTestDht(mkDht(Q_ID)), now: () => nowRef.t, topicLifetime: false, oneShotRead: qOneShot });
  Q.nodeId = Q_ID; Q.setLogSink(() => {});
  const sent = [];
  Q._send = (type, payload) => { sent.push({ type, payload }); if (type === T.SUB) H._onSub(payload, { targetId: H_ID, isTerminal: true, hopCount: 1, originId: idHex(Q_ID), fromId: idHex(Q_ID) }); };
  H._route = (target, type, payload) => { if (type === T.DELIVER && target === Q_ID) Q._onDeliver(payload, { targetId: Q_ID }); return { consumed: true }; };
  let role = null;
  if (!noRole) { role = makeRole(TB, true, nowRef.t); H.axonRoles.set(TB, role); }
  return { H, Q, role, sent, H_ID, Q_ID };
}

{ // A exact hit
  const { H, Q, role, sent } = pair();
  const b1 = await body(1, nowRef.t - 5_000), b2 = await body(2, nowRef.t - 1_000);
  H._cachePush(role, b1); H._cachePush(role, b2);
  role.tombstones.set('d'.repeat(64), { killTs: nowRef.t - 100, exp: nowRef.t + 60_000, signer: null, seq: 9 });
  const demand0 = role.lastDemandAt, subs0 = role.subscribers.size;
  const out = await Q.requestPull(TB, b1.msgId, { timeoutMs: 500 });
  check('A an exact hit returns that body', out?.kind === 'response' && out.envelope?.msgId === b1.msgId, JSON.stringify(out));
  check('A the read went out as one SUB with once, corrId and want', sent.length === 1 && sent[0].type === T.SUB && sent[0].payload.once === true && sent[0].payload.want === b1.msgId && typeof sent[0].payload.corrId === 'string', JSON.stringify(sent.map((x) => x.type)));
  check('A the holder seated no subscriber and stamped no demand; the requester holds no role and no subscription',
    role.subscribers.size === subs0 && role.lastDemandAt === demand0 && !Q.axonRoles.has(TB) && !Q.mySubscriptions.has(TB), JSON.stringify({ subs: role.subscribers.size, demand: role.lastDemandAt === demand0 }));
}
{ // B exact miss
  const { H, Q, role } = pair();
  H._cachePush(role, await body(3, nowRef.t - 2_000));
  const out = await Q.requestPull(TB, 'e'.repeat(64), { timeoutMs: 500 });
  check('B an exact miss is "not held": a response with no envelope', out?.kind === 'response' && out.envelope === null, JSON.stringify(out));
}
{ // C latest
  const { H, Q, role } = pair();
  const b4 = await body(4, nowRef.t - 4_000), b5 = await body(5, nowRef.t - 500);
  H._cachePush(role, b4); H._cachePush(role, b5);
  const out = await Q.requestPull(TB, null, { timeoutMs: 500 });
  check('C latest returns the newest', out?.kind === 'response' && out.envelope?.msgId === b5.msgId, JSON.stringify(out?.envelope?.msgId));
}
{ // D no role, eligible
  const { H, Q } = pair({ noRole: true });
  H._regionIneligible = () => false;
  const out = await Q.requestPull(TB, null, { timeoutMs: 500 });
  check('D a terminus with no role answers "not held", and no root is born there', out?.kind === 'response' && out.envelope === null && !H.axonRoles.has(TB), JSON.stringify({ out, role: H.axonRoles.has(TB) }));
}
{ // E no role, ineligible
  const { H, Q } = pair({ noRole: true });
  H._regionIneligible = () => true;
  const out = await Q.requestPull(TB, null, { timeoutMs: 500 });
  check('E a terminus with no role outside the topic\'s region answers "unavailable"', out?.kind === 'unavailable' && !H.axonRoles.has(TB), JSON.stringify(out));
}
{ // F staged holder
  const { H, Q, role } = pair();
  const b6 = await body(6, nowRef.t - 1_000);
  H._cachePush(role, b6); role.staging = { corr: 'x', from: 'y' };
  let answered = false; const oa = H._answerOnce.bind(H); H._answerOnce = (...a) => { if (a[2]) answered = true; return oa(...a); };
  H._stagingIntercept = () => true;               // the staging fence consumes it, as a staged role serves nothing
  const out = await Q.requestPull(TB, b6.msgId, { timeoutMs: 200 });
  check('F a staged holder does not answer an exact read from its cache', !answered && out?.kind === 'timeout', JSON.stringify(out));
}
{ // G binding
  const { Q, Q_ID } = pair();
  const pend = (want) => { const p = Q.requestPull(TB, want, { timeoutMs: 300 }); const corr = [...Q._pending.keys()].at(-1); return { p, corr }; };
  const b7 = await body(7, nowRef.t - 1_000), b8 = await body(8, nowRef.t - 900);
  Q._send = () => {};
  const g1 = pend(b7.msgId);
  Q._onDeliver({ topicId: idHex(OB), once: true, corrId: g1.corr, subscriberId: idHex(Q_ID), status: 'ok', held: true, msgs: [b7] }, { targetId: Q_ID });
  const stillPending1 = Q._pending.has(g1.corr);
  Q._onDeliver({ topicId: idHex(TB), once: true, corrId: g1.corr, subscriberId: idHex(Q_ID ^ 1n), status: 'ok', held: true, msgs: [b7] }, { targetId: Q_ID });
  const stillPending2 = Q._pending.has(g1.corr);
  check('G a reply for another topic, or for another requester, leaves the pending read alone', stillPending1 && stillPending2, JSON.stringify({ stillPending1, stillPending2 }));
  Q._onDeliver({ topicId: idHex(TB), once: true, corrId: g1.corr, subscriberId: idHex(Q_ID), status: 'ok', held: true, msgs: [b8] }, { targetId: Q_ID });
  const o1 = await g1.p;
  const g2 = pend(null);
  Q._onDeliver({ topicId: idHex(TB), once: true, corrId: g2.corr, subscriberId: idHex(Q_ID), status: 'ok', held: true, msgs: [b7, b8] }, { targetId: Q_ID });
  const o2 = await g2.p;
  const g3 = pend(null);
  Q._onDeliver({ topicId: idHex(TB), once: true, corrId: g3.corr, subscriberId: idHex(Q_ID), status: 'unavailable', held: false, msgs: [b7] }, { targetId: Q_ID });
  const o3 = await g3.p;
  check('G a held body that is not the id asked for, two bodies, or unavailable with a body, each settle as invalid-response',
    o1?.kind === 'invalid-response' && o2?.kind === 'invalid-response' && o3?.kind === 'invalid-response', JSON.stringify([o1?.kind, o2?.kind, o3?.kind]));
}
{ // H watch and read back
  const { H, Q, role, Q_ID } = pair();
  const b9 = await body(9, nowRef.t - 1_000);
  H._cachePush(role, b9);
  Q.mySubscriptions.set(TB, { createdAt: nowRef.t, since: 0, lastRenewSent: nowRef.t, interval: 1000, replayLatest: false, standing: false });
  role.subscribers.set(idHex(Q_ID), { lastSeen: nowRef.t });
  Q._attach.set(TB, { gen: { root: idHex(H.nodeId), epoch: 1 }, from: idHex(H.nodeId), nonce: null, seq: 0, attempts: new Map(), committed: 0 });
  const subRec = Q.mySubscriptions.get(TB), att = Q._attach.get(TB), entry = role.subscribers.get(idHex(Q_ID));
  const out = await Q.requestPull(TB, b9.msgId, { timeoutMs: 500 });
  check('H a read-back on a watched topic returns the body', out?.kind === 'response' && out.envelope?.msgId === b9.msgId, JSON.stringify(out?.kind));
  check('H the requester\'s subscription, its attachment and the holder\'s subscriber entry are the same objects after',
    Q.mySubscriptions.get(TB) === subRec && Q._attach.get(TB) === att && role.subscribers.get(idHex(Q_ID)) === entry && role.subscribers.size === 1,
    JSON.stringify({ sub: Q.mySubscriptions.get(TB) === subRec, att: Q._attach.get(TB) === att, entry: role.subscribers.get(idHex(Q_ID)) === entry }));
}
{ // J a relay's miss climbs to the root
  const H_ID = TB ^ (1n << 10n), R_ID = TB ^ (1n << 20n), Q_ID = TB ^ (1n << 30n);
  const H = new AxonaManager({ dht: sealTestDht(mkDht(H_ID)), now: () => nowRef.t, topicLifetime: false }); H.nodeId = H_ID; H.setLogSink(() => {});
  const R = new AxonaManager({ dht: sealTestDht(mkDht(R_ID)), now: () => nowRef.t, topicLifetime: false }); R.nodeId = R_ID; R.setLogSink(() => {});
  const Q = new AxonaManager({ dht: sealTestDht(mkDht(Q_ID)), now: () => nowRef.t, topicLifetime: false, oneShotRead: true }); Q.nodeId = Q_ID; Q.setLogSink(() => {});
  const root = makeRole(TB, true, nowRef.t); H.axonRoles.set(TB, root);
  const relay = makeRole(TB, false, nowRef.t); R.axonRoles.set(TB, relay); R._upstream.set(TB, [idHex(H_ID)]);
  const old = await body(11, nowRef.t - 6_000), cur = await body(12, nowRef.t - 1_000);
  H._cachePush(root, old); H._cachePush(root, cur); R._cachePush(relay, cur);   // the relay saw only the newest
  const via = [];
  Q._send = (type, payload) => { if (type === T.SUB) R._onSub(payload, { targetId: R_ID, isTerminal: true, hopCount: 1, originId: idHex(Q_ID) }); };
  R._route = (target, type, payload) => { via.push(type); if (target === H_ID && type === T.SUB) H._onSub(payload, { targetId: H_ID, isTerminal: true, hopCount: 2, originId: idHex(R_ID) }); else if (target === Q_ID) Q._onDeliver(payload, { targetId: Q_ID }); return { consumed: true }; };
  H._route = (target, type, payload) => { if (target === Q_ID && type === T.DELIVER) Q._onDeliver(payload, { targetId: Q_ID }); return { consumed: true }; };
  const out = await Q.requestPull(TB, old.msgId, { timeoutMs: 500 });
  check('J a relay that misses an exact id sends the read on to its root, which answers it',
    out?.kind === 'response' && out.envelope?.msgId === old.msgId && via[0] === T.SUB, JSON.stringify({ kind: out?.kind, via }));
  const outHit = await Q.requestPull(TB, cur.msgId, { timeoutMs: 500 });
  check('J a relay that holds the exact id answers it on the way', outHit?.kind === 'response' && outHit.envelope?.msgId === cur.msgId, JSON.stringify(outHit?.kind));
  R._upstream.delete(TB);
  const outNo = await Q.requestPull(TB, old.msgId, { timeoutMs: 500 });
  check('J a relay that misses and has no upstream answers "unavailable", never "not held"', outNo?.kind === 'unavailable', JSON.stringify(outNo?.kind));
}
{ // I option off
  const { Q, sent } = pair({ qOneShot: false });
  Q._send = (type, payload) => sent.push({ type, payload });
  const p = Q.requestPull(TB, null, { timeoutMs: 50 });
  await p;
  check('I with the option off the read goes out as T.PULL, as today', sent.length === 1 && sent[0].type === T.PULL, JSON.stringify(sent.map((x) => x.type)));
}

clearInterval(keepAlive);
console.log(`\nfence_one_shot_read: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
