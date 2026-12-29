// =====================================================================
// fence_republish_refresh.mjs — a refresh, asked for by name, gives a held
// message a new hold and delivers it again. A plain repeat does neither.
//
// David 2026-12-28: "Re-publishing should extend a message's 24-hour lifetime."
// then "Go with A for republish." then "Refresh by name." then "Yes, ship the
// refresh switch off until the fleet is updated."
// Design: axona-docs architecture/Republish-Extends-The-Hold-v0.3.md.
//
// peer.pub builds a new envelope, with a new signed time, on every call. An
// application that lost an acknowledgement calls pub again with the same body
// (axona-chat does). That must stay a duplicate (Aster e0ef5d8a). Only
// pub(..., { refresh: true }) refreshes, and only while the root has
// republishRefresh on (env REPUBLISH_REFRESH, default OFF).
//
// PART A: two peers, the switch ON at both. PART B: the switch OFF.
// PART C: five peers, so the refresh crosses a RELAY to a subscriber below it.
// Run: node test/fence_republish_refresh.mjs
// =====================================================================
import { AxonaPeer, AxonaDomain, NeuronNode, AxonaManager, Synapse,
         SimNetwork, simTransport, createNodeIdentity, createAuthorIdentity, clz264,
         verifyEnvelope, ANONYMOUS } from '../src/index.js';
import * as kernel from '../src/index.js';
import { T as PT } from '../src/pubsub/constants.js';
import { readDispatchCapability } from '../src/registry/index.js';
import { sealTestDht } from './lib/testCapability.mjs';

let passed = 0, failed = 0;
const check = (label, ok, x = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + x}`); ok ? passed++ : failed++; };
const wait  = (ms) => new Promise(r => setTimeout(r, ms));
const REGION = { lat: 38, lng: -77 };

async function makePeer(network, mopts = {}) {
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
  peer._axonaManager = new AxonaManager({ dht: sealTestDht(dht), ...mopts });
  return { peer, id };
}
function admit(localPeer, remoteHex) {
  const rb = BigInt('0x' + remoteHex);
  const syn = new Synapse({ peerId: rb, latencyMs: 1, stratum: clz264(localPeer._node.id ^ rb) });
  syn.weight = 0.5; syn.inertia = 0; syn._addedBy = 'test';
  localPeer._node.synaptome.set(rb, syn);
}

const hexOf = (p) => p.id.id.toLowerCase();
const rootOf = (P, id) => { for (const p of P) for (const [k, r] of p.peer._axonaManager.axonRoles) if (r.isRoot && r.cacheIds.has(id)) return { p, role: r, tid: k }; return null; };
const heldOf = (role, id) => role.cache.filter((c) => c.msgId === id);
// The author's signed refresh request for one envelope (Republish v0.7): what makes a later copy a refresh.
const reqFor = (env, author, tHex, ts = Date.now()) => kernel.buildRefresh({ topicId: tHex, msgId: env.msgId, pubTs: env.ts, pubSeq: env.seq, ts, identity: author });

async function mesh(n, mopts) {
  const net = new SimNetwork(); const P = [];
  for (let i = 0; i < n; i++) P.push(await makePeer(net, mopts));
  for (let i = 0; i < n; i++) for (let j = i + 1; j < n; j++) {
    await P[i].peer._transport.openConnection(P[j].id.id);
    admit(P[i].peer, P[j].id.id); admit(P[j].peer, P[i].id.id);
  }
  await wait(80);
  return P;
}

async function partA() {
  console.log('\nPART A — two peers, the switch ON');
  const [A, B] = await mesh(2, { republishRefresh: true, rootReplicas: 0 });
  const author = await createAuthorIdentity();
  const topic = { region: 'useast', name: 'republish-refresh-a' };
  const rows = []; await B.peer.sub(topic, (r) => rows.push(r), { since: 'all' }); await wait(120);
  const body = { v: 1, text: 'held, then refreshed' };
  const of = (id) => rows.filter((r) => r.msgId === id && !r.deleted);

  const id = await A.peer.pub(topic, body, { signWith: author }); await wait(250);
  check('the first publication is delivered once', of(id).length === 1, String(of(id).length));
  const R = rootOf([A, B], id);
  check('a root holds it', !!R); if (!R) return;
  const first = heldOf(R.role, id)[0], row1 = of(id)[0];

  // 1. A PLAIN REPEAT: a new envelope, a later signed time, the same id. A duplicate.
  await wait(30);
  const id2 = await A.peer.pub(topic, body, { signWith: author }); await wait(300);
  check('a plain repeat has the same msgId', id2 === id);
  check('a plain repeat is NOT delivered again', of(id).length === 1, String(of(id).length));
  check('the root still holds ONE entry, at the FIRST stamp', heldOf(R.role, id).length === 1 && heldOf(R.role, id)[0].publishTs === first.publishTs);

  // 2. A REFRESH.
  const seqBefore = R.role.seq;
  const id3 = await A.peer.pub(topic, body, { signWith: author, refresh: true }); await wait(350);
  check('a refresh has the same msgId', id3 === id);
  check('a refresh IS delivered again: two rows, one msgId', of(id).length === 2, String(of(id).length));
  const held = heldOf(R.role, id);
  check('the root holds ONE entry for the id', held.length === 1, String(held.length));
  check('at a LATER stamp: the hold was renewed', held[0] && held[0].publishTs > first.publishTs, JSON.stringify({ was: first.publishTs, now: held[0]?.publishTs }));
  check('it took the NEXT seq', held[0] && held[0].seq === seqBefore + 1 && R.role.seq === seqBefore + 1, JSON.stringify({ before: seqBefore, held: held[0]?.seq }));
  check('the cache byte count is that of the entries held', R.role.cacheBytes === R.role.cache.reduce((t, c) => t + c.bytes, 0));
  const row2 = of(id)[1];
  if (row2) {
    check('the refreshed row carries the root\'s new ts and seq', row2.ts === held[0].publishTs && row2.seq === held[0].seq);
    check('and a LATER publisher time than the first row', row2.publisherTs > row1.publisherTs, JSON.stringify({ a: row1.publisherTs, b: row2.publisherTs }));
    for (const [n, r] of [['first', row1], ['refreshed', row2]]) { const v = await kernel.verifyDelivered(r); check(`verifyDelivered passes on the ${n} row`, v.ok === true && v.signed === true && v.signerPubkey === author.pubkeyHex, JSON.stringify(v)); }
  }

  // 3. THE SAME REFRESH ENVELOPE AGAIN (the write flight re-sending one envelope): a duplicate.
  const am = R.p.peer._axonaManager;
  const tHexA = R.tid.toString(16).padStart(66, '0');
  check('the root\'s entry KEEPS the request that refreshed it, naming this publication', !!held[0]?.req && held[0].req.msgId === id && held[0].req.pubTs === JSON.parse(held[0].json).ts && held[0].req.signerPubkey === author.pubkeyHex, JSON.stringify(held[0]?.req));
  const again = await am._ingestPublish(R.role, held[0].json, null, held[0].req);
  check('the same PAIR arriving again is dup', again.ok === true && again.dup === true, JSON.stringify(again));
  // 4. AN OLDER envelope asking for a refresh: a duplicate. It never undoes a newer one.
  const older = await am._ingestPublish(R.role, first.json, null, await reqFor(JSON.parse(first.json), author, tHexA, held[0].req.ts - 5));
  check('an OLDER request, for the earlier envelope, is dup', older.ok === true && older.dup === true, JSON.stringify(older));
  check('and the held entry is unchanged', heldOf(R.role, id)[0].publishTs === held[0].publishTs && of(id).length === 2);

  // 4b. DURING A MERGE ROUND a pinned entry is not replaced: refused, unacknowledged, nothing changed.
  { const env = await kernel.buildEnvelope({ topic: JSON.parse(held[0].json).topic, message: body, seq: 99, identity: author, sign: true, ts: Date.now() + 5 });
    const mg = R.role.merge || (R.role.merge = {}); const pins0 = mg.pins; mg.pins = new Set([id]);
    const r = await am._ingestPublish(R.role, JSON.stringify(env), null, await reqFor(env, author, tHexA, held[0].req.ts + 5));
    mg.pins = pins0;
    check('a refresh of an id PINNED by a merge round is DEFERRED: acknowledged as settled, not refreshed', r.ok === true && r.dup === true && r.refreshDeferred === true, JSON.stringify(r));
    check('and nothing changed', heldOf(R.role, id).length === 1 && heldOf(R.role, id)[0].publishTs === held[0].publishTs && of(id).length === 2); }
  // 4c. `completing` is a round too (Orion 7b015b48): between the gate closing and custody being filled.
  { const env = await kernel.buildEnvelope({ topic: JSON.parse(held[0].json).topic, message: body, seq: 98, identity: author, sign: true, ts: Date.now() + 6 });
    const mg = R.role.merge || (R.role.merge = {}); const c0 = mg.completing; mg.completing = { corr: 'x', winner: 'y', winnerEpoch: 1 };
    const r = await am._ingestPublish(R.role, JSON.stringify(env), null, await reqFor(env, author, tHexA, held[0].req.ts + 6));
    mg.completing = c0;
    check('a refresh while the merge is COMPLETING is DEFERRED: acknowledged as settled, not refreshed', r.ok === true && r.dup === true && r.refreshDeferred === true, JSON.stringify(r));
    check('and nothing changed', heldOf(R.role, id).length === 1 && heldOf(R.role, id)[0].publishTs === held[0].publishTs && of(id).length === 2); }
  // 4e. THE ROUND-ABORT DEFECT (note v0.5). A refresh forwarded to the winner during a round was refused
  // with NO ack; the loser's merge flight reads four seconds of silence as the winner gone and aborts the
  // round. Through the real PUB handler: the root must ANSWER, and must not refresh.
  { const env = await kernel.buildEnvelope({ topic: JSON.parse(held[0].json).topic, message: body, seq: 97, identity: author, sign: true, ts: Date.now() + 7 });
    const mg = R.role.merge || (R.role.merge = {}); const r0 = mg.reserve; mg.reserve = { entries: 8, bytes: 65536 };
    const acks = []; const a0 = am._sendIngestAck.bind(am); am._sendIngestAck = (...a) => { acks.push(a); };
    const tHex = R.tid.toString(16).padStart(66, '0');
    const out = await am._onPub({ topicId: tHex, json: JSON.stringify(env), refreshReq: await reqFor(env, author, tHexA, held[0].req.ts + 7), via: [] }, { fromId: hexOf(A), targetId: am.nodeId, isTerminal: true });
    am._sendIngestAck = a0; mg.reserve = r0;
    check('the PUB handler consumed it', out === 'consumed', String(out));
    check('the root ANSWERED the refresh it would not take (no silence for a merge flight to read)', acks.length === 1 && acks[0][2] === id, JSON.stringify(acks.map((x) => x[2])));
    check('and did not refresh: one entry, the same stamp, nothing delivered', heldOf(R.role, id).length === 1 && heldOf(R.role, id)[0].publishTs === held[0].publishTs && of(id).length === 2); }
  // 4d. ONE delivery record per id at the subscriber (Orion 7b015b48): stamp and signed time evict and reset together.
  { const bam = B.peer._axonaManager; const rec = bam._appDelivered.get(R.tid.toString(16) + ':' + id);
    check('the subscriber keeps the root stamp and the signed time in ONE record', !!rec && typeof rec === 'object' && rec.ts === held[0].publishTs && rec.signed === JSON.parse(held[0].json).ts, JSON.stringify(rec));
    check('there is no second map to fall out of step', !('_appSignedTs' in bam));
    const before = rows.length; bam.pubsubResetTopicConsumption(R.tid);
    check('a consumption reset clears the record whole', bam._appDelivered.get(R.tid.toString(16) + ':' + id) === undefined);
    bam._deliverToApp(R.tid, held[0].json, id, held[0].publishTs, held[0].seq);
    check('after a reset the held copy is delivered once, as a first delivery', rows.length === before + 1);
    bam._deliverToApp(R.tid, held[0].json, id, held[0].publishTs, held[0].seq);
    check('and not twice', rows.length === before + 1); }

  // 5. UNSIGNED: no refresh.
  const anon = { v: 1, text: 'no author' };
  const u1 = await A.peer.pub(topic, anon, { signWith: ANONYMOUS }); await wait(250);
  await wait(20); await A.peer.pub(topic, anon, { signWith: ANONYMOUS, refresh: true }); await wait(300);
  check('an UNSIGNED message is not refreshed: delivered once', of(u1).length === 1, String(of(u1).length));

  // 6. A KILLED message is not revived by a refresh.
  const kb = { v: 1, text: 'to be killed' };
  const k1 = await A.peer.pub(topic, kb, { signWith: author }); await wait(250);
  await A.peer.kill(topic, k1, { signWith: author }); await wait(300);
  const n0 = of(k1).length;
  const heldBefore = R.role.cacheIds.has(k1);
  check('the kill removed it from the root', heldBefore === false);
  // 6b. A KILL STILL WINS at the subscriber (found by fence_kill_claims_state APPb on the first full run):
  // a LATER-signed copy whose root stamp is at or below a kill the app has seen is not delivered.
  { const killRow = rows.find((r) => r.msgId === k1 && r.deleted); const bam = B.peer._axonaManager;
    check('the subscriber saw the kill', !!killRow && Number.isFinite(killRow.ts));
    if (killRow) {
      const late = await kernel.buildEnvelope({ topic: JSON.parse(first.json).topic, message: kb, seq: 77, identity: author, sign: true, ts: Date.now() + 9 });
      const before = rows.length;
      bam._deliverToApp(R.tid, JSON.stringify(late), k1, killRow.ts - 1, 500);
      check('a later-signed copy stamped BELOW the seen kill is not delivered', rows.length === before, String(rows.length - before));
      bam._deliverToApp(R.tid, JSON.stringify(late), k1, killRow.ts, 501);
      check('nor one stamped AT the kill', rows.length === before, String(rows.length - before)); } }
  return { A, B, author, topic, id, of, R, n0, k1, kb };
}

async function partB() {
  console.log('\nPART B — the switch OFF (the default): a refresh is a plain repeat');
  const [A, B] = await mesh(2, { rootReplicas: 0 });
  const author = await createAuthorIdentity();
  const topic = { region: 'useast', name: 'republish-refresh-b' };
  const rows = []; await B.peer.sub(topic, (r) => rows.push(r), { since: 'all' }); await wait(120);
  const body = { v: 1, text: 'switch off' };
  const id = await A.peer.pub(topic, body, { signWith: author }); await wait(250);
  const R = rootOf([A, B], id); check('a root holds it', !!R); if (!R) return;
  check('the switch reads off by default', R.p.peer._axonaManager._republishRefresh === false);
  const stamp = heldOf(R.role, id)[0].publishTs;
  await wait(30); await A.peer.pub(topic, body, { signWith: author, refresh: true }); await wait(300);
  check('refresh: true is NOT delivered again', rows.filter((r) => r.msgId === id).length === 1);
  check('and the hold is NOT renewed', heldOf(R.role, id).length === 1 && heldOf(R.role, id)[0].publishTs === stamp);
}

async function partC() {
  console.log('\nPART C — five peers: the refresh crosses a relay to a subscriber below it');
  const P = await mesh(5, { republishRefresh: true, rootReplicas: 0, maxDirect: 2 });
  const author = await createAuthorIdentity();
  const topic = { region: 'useast', name: 'republish-refresh-c' };
  const rows = P.map(() => []);
  for (let i = 0; i < P.length; i++) await P[i].peer.sub(topic, (r) => rows[i].push(r), { since: 'all' });
  await wait(400);
  const body = { v: 1, text: 'through a relay' };
  const id = await P[0].peer.pub(topic, body, { signWith: author });
  let relay = -1, child = -1;
  for (let t = 0; t < 60 && relay < 0; t++) {
    await wait(100);
    for (let i = 0; i < P.length && relay < 0; i++) for (const [, r] of P[i].peer._axonaManager.axonRoles) {
      if (r.isRoot || !r.cacheIds.has(id)) continue;
      const c = P.findIndex((q, j) => j !== i && r.subscribers.has(hexOf(q)) && rows[j].some((x) => x.msgId === id));
      if (c >= 0) { relay = i; child = c; }
    }
  }
  check('a non-root relay holds the body and has a subscriber below it', relay >= 0 && child >= 0); if (relay < 0) return;
  check('all five received it once', rows.every((r) => r.filter((x) => x.msgId === id).length === 1), JSON.stringify(rows.map((r) => r.filter((x) => x.msgId === id).length)));
  await wait(30); await P[0].peer.pub(topic, body, { signWith: author }); await wait(500);
  check('a plain repeat reaches nobody a second time', rows.every((r) => r.filter((x) => x.msgId === id).length === 1), JSON.stringify(rows.map((r) => r.filter((x) => x.msgId === id).length)));
  await P[0].peer.pub(topic, body, { signWith: author, refresh: true }); await wait(900);
  check('after the refresh ALL FIVE hold two rows, the child below the relay included', rows.every((r) => r.filter((x) => x.msgId === id).length === 2), JSON.stringify(rows.map((r) => r.filter((x) => x.msgId === id).length)));
  const rr = [...P[relay].peer._axonaManager.axonRoles.values()].find((r) => r.cache.some((c) => c.msgId === id));
  const R = rootOf(P, id);
  check('the relay holds ONE entry for the id, at the root\'s new stamp', !!rr && !!R && heldOf(rr, id).length === 1 && heldOf(rr, id)[0].publishTs === heldOf(R.role, id)[0].publishTs,
    JSON.stringify({ relay: rr && heldOf(rr, id).map((c) => c.publishTs), root: R && heldOf(R.role, id).map((c) => c.publishTs) }));
  const c2 = rows[child].filter((x) => x.msgId === id)[1];
  if (c2) { const v = await kernel.verifyDelivered(c2); check('the child\'s refreshed row verifies as the author\'s', v.ok === true && v.signed === true && v.signerPubkey === author.pubkeyHex, JSON.stringify(v)); }
  // A FORGED replacement: this path is unverified, so a relay VERIFIES a copy before it replaces a held body.
  { const ram = P[relay].peer._axonaManager; const h = heldOf(rr, id)[0];
    const tHexC = [...ram.axonRoles.entries()].find(([, r]) => r === rr)[0].toString(16).padStart(66, '0');
    check('the RELAY kept the request with the entry it re-fanned', !!h.req && h.req.msgId === id, JSON.stringify(h.req));
    const forged = JSON.parse(h.json); forged.ts += 60_000;                       // a later signed time, the signature no longer valid
    const took = await ram._refreshedCopy(rr, { json: JSON.stringify(forged), msgId: id, publishTs: h.publishTs + 60_000, seq: h.seq + 1, req: await reqFor(forged, author, tHexC, h.req.ts + 60_000) });
    check('a copy with a later time and a BAD signature does not replace the held body', took === false && heldOf(rr, id).length === 1 && heldOf(rr, id)[0].json === h.json, String(took));
    const other = JSON.parse(h.json); other.ts += 60_000; other.msgId = 'f'.repeat(64);
    check('nor does a copy whose body names another msgId', (await ram._refreshedCopy(rr, { json: JSON.stringify(other), msgId: id, publishTs: h.publishTs + 60_000, seq: h.seq + 1, req: await reqFor(other, author, tHexC, h.req.ts + 60_000) })) === false && heldOf(rr, id)[0].json === h.json);
    // the shared guard reaches the relay (Aster 45cff463): a pinned id is not replaced there either
    { const nxt = await kernel.buildEnvelope({ topic: JSON.parse(h.json).topic, message: body, seq: 55, identity: author, sign: true, ts: JSON.parse(h.json).ts + 70 });
      const mm = { json: JSON.stringify(nxt), msgId: id, publishTs: h.publishTs + 70_000, seq: h.seq + 1, req: await reqFor(nxt, author, tHexC, h.req.ts + 70) };
      check('an authentic LATER-SIGNED copy with NO request does not replace a relay\'s entry: a retry is not a refresh', (await ram._refreshedCopy(rr, { ...mm, req: undefined })) === false && heldOf(rr, id)[0].json === h.json);
      const mg = rr.merge || (rr.merge = {}); const p0 = mg.pins; mg.pins = new Set([id]);
      check('an AUTHENTIC later copy does not replace a relay\'s PINNED entry', (await ram._refreshedCopy(rr, mm)) === false && heldOf(rr, id)[0].json === h.json);
      mg.pins = p0;
      // A FORGED BASELINE (Aster 45cff463, my point d): the relay cached a copy that never verified, claiming a far-future time.
      const real = heldOf(rr, id)[0]; const fake = JSON.parse(real.json); fake.ts += 86_400_000; const realJson = real.json; real.json = JSON.stringify(fake);
      const took2 = await ram._refreshedCopy(rr, mm);
      check('a forged held copy with a far-future time gives way to the authentic one', took2 === true && !rr.cacheIds.has(id), String(took2));
      ram._cachePush(rr, { msgId: id, publishTs: real.publishTs, json: realJson, seq: real.seq, ...(real.req ? { req: real.req } : {}) }); }
    { const hh = heldOf(rr, id)[0]; check('nor the SAME pair again', (await ram._refreshedCopy(rr, { json: hh.json, msgId: id, publishTs: hh.publishTs + 500, seq: hh.seq, req: hh.req })) === false && heldOf(rr, id).length === 1); } }
  // A REPLAYED copy at the same signed time is still dropped by the application filter.
  const before = rows[child].length;
  P[relay].peer._axonaManager._replayTo(rr, hexOf(P[child]), 0, false); await wait(300);
  check('a replay of what the child already has delivers nothing new', rows[child].length === before, String(rows[child].length - before));
}

async function partD() {
  console.log('\nPART D — replicas: every holder of the id ends at the refreshed copy');
  const P = await mesh(4, { republishRefresh: true, rootReplicas: 2 });
  const author = await createAuthorIdentity();
  const topic = { region: 'useast', name: 'republish-refresh-d' };
  const rows = []; await P[3].peer.sub(topic, (r) => rows.push(r), { since: 'all' }); await wait(200);
  const body = { v: 1, text: 'replicated, then refreshed' };
  const id = await P[0].peer.pub(topic, body, { signWith: author });
  const holders = () => P.map((p) => [...p.peer._axonaManager.axonRoles.values()].find((r) => r.cacheIds.has(id))).filter(Boolean);
  let R = null;
  for (let t = 0; t < 80; t++) { await wait(100); R = rootOf(P, id); if (R && holders().length >= 2) break; }
  check('the root and at least one other node hold the body (a replica)', !!R && holders().length >= 2, String(holders().length));
  if (!R || holders().length < 2) return;
  const n0 = holders().length, stamp0 = heldOf(R.role, id)[0].publishTs;
  await wait(30); await P[0].peer.pub(topic, body, { signWith: author, refresh: true });
  let ok = false, snap = null;
  for (let t = 0; t < 120 && !ok; t++) {
    await wait(100);
    const rs = heldOf(R.role, id);
    snap = holders().map((r) => heldOf(r, id).map((c) => c.publishTs));
    ok = rs.length === 1 && rs[0].publishTs > stamp0 && snap.every((h) => h.length === 1 && h[0] === rs[0].publishTs);
  }
  check('the root refreshed', heldOf(R.role, id).length === 1 && heldOf(R.role, id)[0].publishTs > stamp0);
  check('no holder lost the id', holders().length >= n0, JSON.stringify({ before: n0, after: holders().length }));
  check('EVERY holder has ONE entry for the id, at the root\'s new stamp', ok, JSON.stringify({ root: heldOf(R.role, id).map((c) => c.publishTs), holders: snap }));
  check('every holder\'s byte count is that of its entries', holders().every((r) => r.cacheBytes === r.cache.reduce((t, c) => t + c.bytes, 0)));
  check('the subscriber received it twice', rows.filter((r) => r.msgId === id).length === 2, String(rows.filter((r) => r.msgId === id).length));

  // The three conditions a holder applies, one at a time, on a NON-ROOT holder.
  const hp = P.find((p) => [...p.peer._axonaManager.axonRoles.values()].some((r) => !r.isRoot && r.cacheIds.has(id)));
  check('a non-root holder exists', !!hp); if (!hp) return;
  const ham = hp.peer._axonaManager, hr = [...ham.axonRoles.values()].find((r) => !r.isRoot && r.cacheIds.has(id));
  const cur = () => heldOf(hr, id)[0];
  const h0 = cur();
  // (1) THE SAME ENVELOPE under a HIGHER root stamp: another root's stamp in a split. Not a newer copy.
  const r1 = await ham._ingestStamped(hr, { json: h0.json, msgId: id, publishTs: h0.publishTs + 5000, seq: h0.seq + 5 });
  check('the same envelope at a higher root stamp is held, not replaced', r1 === 'held' && cur().publishTs === h0.publishTs && heldOf(hr, id).length === 1, String(r1));
  const later = await kernel.buildEnvelope({ topic: JSON.parse(h0.json).topic, message: body, seq: 91, identity: author, sign: true, ts: JSON.parse(h0.json).ts + 50 });
  const tHexD = [...ham.axonRoles.entries()].find(([, r]) => r === hr)[0].toString(16).padStart(66, '0');
  check('the non-root holder KEPT the request with its copy', !!h0.req && h0.req.msgId === id, JSON.stringify(h0.req));
  const laterReq = await reqFor(later, author, tHexD, h0.req.ts + 50);
  // A LATER-SIGNED COPY WITH NO REQUEST (Aster 06fcc0a7): a retry. Covered, held, nothing replaced.
  check('a later-signed copy with NO request is covered by the held copy', ham._bodyCovers(hr, { json: JSON.stringify(later), msgId: id, publishTs: h0.publishTs + 5000 }) === true);
  { const r0 = await ham._ingestStamped(hr, { json: JSON.stringify(later), msgId: id, publishTs: h0.publishTs + 5000, seq: h0.seq + 5 }); check('and is held, not taken', r0 === 'held' && cur().json === h0.json && cur().publishTs === h0.publishTs, String(r0)); }
  // (3) PINNED by a merge round: not replaced during the round.
  const mg = hr.merge || (hr.merge = {}); const pins0 = mg.pins; mg.pins = new Set([id]);
  const r3 = await ham._ingestStamped(hr, { json: JSON.stringify(later), msgId: id, publishTs: h0.publishTs + 5000, seq: h0.seq + 5, req: laterReq });
  mg.pins = pins0;
  check('a later publication of a PINNED id is held, not replaced', r3 === 'held' && cur().json === h0.json, String(r3));
  // THE HOLDER'S ANSWER (Aster 0592e99e): a pinned holder that kept the OLD copy has NOT retained the pushed
  // publication. No ack, the chain withheld. After the pin goes and the copy lands, it has.
  { const tHex = [...ham.axonRoles.entries()].find(([, r]) => r === hr)[0].toString(16).padStart(66, '0');
    const push = { topicId: tHex, rd: { hw: h0.publishTs + 5000, since: null }, msgs: [{ json: JSON.stringify(later), msgId: id, publishTs: h0.publishTs + 5000, seq: h0.seq + 5, req: laterReq }], dels: [] };
    const mg2 = hr.merge || (hr.merge = {}); const p2 = mg2.pins; mg2.pins = new Set([id]);
    await ham._ingestStamped(hr, push.msgs[0]);
    const ans = ham._replicaRetained(push, hexOf(R.p), 'inline');
    check('a PINNED holder still holding the old copy does not answer retained', ans === false && cur().json === h0.json, String(ans));
    check('and its replica chain is withheld', hr.replicaChain === null, JSON.stringify(hr.replicaChain));
    check('the same envelope under a higher root stamp IS covered', ham._bodyCovers(hr, { json: h0.json, msgId: id, publishTs: h0.publishTs + 9000 }) === true);
    mg2.pins = p2; }
  // an OPEN merge offer or pull is a round too (Aster 45cff463): role.sync
  { const sy = hr.sync || (hr.sync = {}); const om = sy.openMerges; sy.openMerges = new Map([['corr-x', { state: 'offered' }]]);
    const r5 = await ham._ingestStamped(hr, { json: JSON.stringify(later), msgId: id, publishTs: h0.publishTs + 5000, seq: h0.seq + 5, req: laterReq });
    sy.openMerges = om;
    check('a later publication while a merge OFFER is open is held, not replaced', r5 === 'held' && cur().json === h0.json, String(r5)); }
  // and with all three satisfied it IS taken
  const r4 = await ham._ingestStamped(hr, { json: JSON.stringify(later), msgId: id, publishTs: h0.publishTs + 5000, seq: h0.seq + 5, req: laterReq });
  check('unpinned, later, at a higher stamp: taken, one entry', r4 === 'held' && heldOf(hr, id).length === 1 && cur().publishTs === h0.publishTs + 5000 && cur().json !== h0.json, String(r4));
  { const tHex = [...ham.axonRoles.entries()].find(([, r]) => r === hr)[0].toString(16).padStart(66, '0');
    const push = { topicId: tHex, rd: { hw: h0.publishTs + 5000, since: null }, msgs: [{ json: JSON.stringify(later), msgId: id, publishTs: h0.publishTs + 5000, seq: h0.seq + 5, req: laterReq }], dels: [] };
    check('once the copy has landed the holder answers retained and stands its chain', ham._replicaRetained(push, hexOf(R.p), 'inline') === true && hr.replicaChain?.hw === h0.publishTs + 5000, JSON.stringify(hr.replicaChain)); }
  // r6 (Orion 5c38dd1f, Aster 4954eaff): WHICH COPY IS LATER IS THE PUBLISHER'S SIGNED TIME ALONE. Two roots'
  // stamps are two clocks; across a split the later publication can carry the LOWER root stamp.
  { const h1 = cur(), t1 = JSON.parse(h1.json).ts, tp = JSON.parse(h1.json).topic;
    const later2 = await kernel.buildEnvelope({ topic: tp, message: body, seq: 92, identity: author, sign: true, ts: t1 + 50 });
    const req2 = await reqFor(later2, author, tHexD, h1.req.ts + 50);
    check('a later REQUEST at a LOWER root stamp is not covered by the held copy', ham._bodyCovers(hr, { json: JSON.stringify(later2), msgId: id, publishTs: h1.publishTs - 3000, req: req2 }) === false);
    check('an OLDER publication at a HIGHER root stamp is covered', ham._bodyCovers(hr, { json: h0.json, msgId: id, publishTs: h1.publishTs + 9000, req: h0.req }) === true);
    const r6 = await ham._ingestStamped(hr, { json: JSON.stringify(later2), msgId: id, publishTs: h1.publishTs - 3000, seq: h1.seq, req: req2 });
    check('a later publication at a LOWER root stamp is taken, one entry', r6 === 'held' && heldOf(hr, id).length === 1 && cur().json === JSON.stringify(later2), String(r6));
    const r7 = await ham._ingestStamped(hr, { json: h1.json, msgId: id, publishTs: cur().publishTs + 9000, seq: h1.seq + 9, req: h1.req });
    check('an OLDER publication at a HIGHER root stamp is held, not taken', r7 === 'held' && cur().json === JSON.stringify(later2), String(r7));
    // the relay's path, same rule
    const later3 = await kernel.buildEnvelope({ topic: tp, message: body, seq: 93, identity: author, sign: true, ts: t1 + 100 });
    const req3 = await reqFor(later3, author, tHexD, req2.ts + 50);
    const before = cur();
    const r8 = await ham._refreshedCopy(hr, { json: JSON.stringify(later3), msgId: id, publishTs: before.publishTs - 1000, seq: before.seq, req: req3 });
    check('the relay path drops the held copy for a later publication at a LOWER root stamp', r8 === true && heldOf(hr, id).length === 0, String(r8));
    ham._cachePush(hr, { msgId: id, publishTs: before.publishTs, json: JSON.stringify(later3), seq: before.seq, req: req3 });
    const r9 = await ham._refreshedCopy(hr, { json: JSON.stringify(later2), msgId: id, publishTs: before.publishTs + 9000, seq: before.seq + 9, req: req2 });
    check('the relay path keeps the held copy against an OLDER publication at a HIGHER root stamp', r9 === false && cur().json === JSON.stringify(later3), String(r9));
    // CUSTODY guards an id against eviction under the caps. A swap keeps the id: custody does not block it.
    const later4 = await kernel.buildEnvelope({ topic: tp, message: body, seq: 94, identity: author, sign: true, ts: t1 + 150 });
    const req4 = await reqFor(later4, author, tHexD, req3.ts + 50);
    const mg3 = hr.merge || (hr.merge = {}); const c0 = mg3.custody; mg3.custody = new Set([id]);
    const r10 = await ham._ingestStamped(hr, { json: JSON.stringify(later4), msgId: id, publishTs: cur().publishTs + 10, seq: cur().seq + 1, req: req4 });
    check('a later publication of an id in CUSTODY is taken', r10 === 'held' && cur().json === JSON.stringify(later4), String(r10));
    check('and the id is still in custody', mg3.custody.has(id) === true);
    mg3.custody = c0; }
}

async function partE() {
  console.log('\nPART E — which publication a confirmation and a receipt answer for');
  const [A, B] = await mesh(2, { republishRefresh: true, rootReplicas: 0 });
  const author = await createAuthorIdentity();
  const topic = { region: 'useast', name: 'republish-refresh-e' };
  const rows = []; await B.peer.sub(topic, (r) => rows.push(r), { since: 'all' }); await wait(120);
  const body = { v: 1, text: 'which publication' };
  const id = await A.peer.pub(topic, body, { signWith: author }); await wait(300);
  const R = rootOf([A, B], id); check('a root holds it', !!R); if (!R) return;
  const ram = R.p.peer._axonaManager, tid = R.tid;
  const heldTs = JSON.parse(heldOf(R.role, id)[0].json).ts;

  // THE PENDING CONFIRMATION (v0.7). A pending REFRESH is settled only by a copy that carries ITS request:
  // never by the msgId alone, never by a signed time.
  const pam = A.peer._axonaManager;
  const tHex = tid.toString(16).padStart(66, '0');
  const later = await kernel.buildEnvelope({ topic: JSON.parse(heldOf(R.role, id)[0].json).topic, message: body, seq: 61, identity: author, sign: true, ts: heldTs + 40 });
  const laterReq = await reqFor(later, author, tHex, heldTs + 41);
  const otherReq = await reqFor(later, author, tHex, heldTs + 42);                      // another operation on the same envelope
  const pend = (refresh) => { pam._pendingPub ??= new Map(); pam._pendingPub.clear(); pam.pubsubPublish(tid, JSON.stringify(later), { postHash: id, ...(refresh ? { refreshReq: laterReq } : {}) }); return [...pam._pendingPub.values()].find((p) => p.msgId === id); };
  const has = () => [...(pam._pendingPub?.values() ?? [])].some((p) => p.msgId === id);
  let p = pend(true);
  check('a pending refresh keeps its PAIR: the request and its opId', !!p && p.opId === laterReq.opId && p.refreshReq?.signature === laterReq.signature, JSON.stringify(p && { opId: p.opId }));
  pam._confirmPending(tid, id);
  check('a confirmation by msgId ALONE does not settle a pending refresh', has() === true);
  pam._confirmPending(tid, id, otherReq.opId);
  check('nor does a copy carrying ANOTHER request for the id', has() === true);
  pam._confirmPending(tid, id, laterReq.opId);
  check('a copy carrying its own opId settles it', has() === false);
  p = pend(false); pam._confirmPending(tid, id);
  check('a PLAIN pending publish is settled by any copy of the id, as before', has() === false);
  p = pend(false); pam._confirmPending(tid, id, otherReq.opId);
  check('and by a copy that happens to carry a request, as before', has() === false);
  pam._pendingPub.clear();
  { // the frame a caller cannot widen: only the nine shaped fields leave the node
    const sentP = []; const s0 = pam._send.bind(pam); pam._send = (type, payload) => { sentP.push({ type, payload }); };
    pam.pubsubPublish(tid, JSON.stringify(later), { postHash: id, refreshReq: { ...laterReq, extra: 'x' } });
    const f1 = sentP.find((x) => x.type === PT.PUB);
    check('a request with a TENTH field is not sent at all: the publish goes out plain', !!f1 && !('refreshReq' in f1.payload), JSON.stringify(f1 && Object.keys(f1.payload)));
    sentP.length = 0; pam._pendingPub.clear();
    pam.pubsubPublish(tid, JSON.stringify(later), { postHash: id, refreshReq: laterReq });
    const f2 = sentP.find((x) => x.type === PT.PUB);
    check('the PUB frame carries the request as payload.refreshReq, and no unsigned flag', !!f2 && f2.payload.refreshReq?.opId === laterReq.opId && !('refresh' in f2.payload), JSON.stringify(f2 && Object.keys(f2.payload)));
    pam._send = s0; pam._pendingPub.clear(); }
  // END TO END at a publisher that reads its own topic: the app-delivery path carries the request.
  { const had = pam.mySubscriptions.has(tid); if (!had) pam.mySubscriptions.set(tid, { since: 0, interval: 5000 });
    const h = heldOf(R.role, id)[0];
    pend(true);
    pam._deliverToApp(tid, h.json, id, h.publishTs, h.seq);
    check('the OLD copy delivered to the publisher\'s own app leaves its refresh pending', has() === true);
    pam._deliverToApp(tid, JSON.stringify(later), id, h.publishTs + 1000, h.seq + 1);
    check('the NEWER envelope delivered with NO request leaves it pending too', has() === true);
    pam._deliverToApp(tid, JSON.stringify(later), id, h.publishTs + 2000, h.seq + 2, laterReq);
    check('the copy delivered with its request settles it', has() === false);
    if (!had) pam.mySubscriptions.delete(tid); pam._pendingPub.clear(); }

  // THE RECEIPT PROBE. "Do you hold this id?" answers for the OLD copy. A probe for a refresh names the
  // REQUEST (ts and opId) and is answered held only when the held entry kept that request, or a later one.
  const sent = []; const route0 = ram._route.bind(ram); ram._route = (to, type, payload) => { sent.push({ type, payload }); return true; };
  const ack0 = ram._sendIngestAck.bind(ram); ram._sendIngestAck = (...a) => { sent.push({ type: 'ACK', payload: a[4] }); };
  const probe = (extra) => { sent.length = 0; ram._onReceiptProbe({ topicId: tHex, msgId: id, op: 'pub', ...extra }, { fromId: hexOf(A), targetId: ram.nodeId }); return sent.map((x) => (x.type === 'ACK' || /ingestack/i.test(String(x.type)) ? 'held' : /nack/i.test(String(x.type)) ? 'not-held' : String(x.type))); };
  check('the probed role is this root\'s', [...ram.axonRoles.keys()].includes(tid));
  const plain = probe({});
  check('a probe that names no request is answered held, as before', plain.join() === 'held', plain.join());
  const ahead = probe({ ts: laterReq.ts, opId: laterReq.opId });
  check('a probe for a request the root has NOT taken is answered not-held, though it holds the id', ahead.join() === 'not-held', ahead.join());
  { const took = await ram._ingestPublish(R.role, JSON.stringify(later), null, laterReq);
    check('the root takes the pair', took.ok === true && took.refreshed === true && took.opId === laterReq.opId, JSON.stringify(took));
    check('and now answers the probe for that request held', probe({ ts: laterReq.ts, opId: laterReq.opId }).join() === 'held');
    const older = probe({ ts: laterReq.ts - 30, opId: '0'.repeat(32) });
    check('a probe for an OLDER request of the id is answered held: a later one covers it', older.join() === 'held', older.join()); }
  ram._route = route0; ram._sendIngestAck = ack0;

  // OVERLAP (Aster 0592e99e). One id, two publications in flight at once.
  { const rootHex = hexOf(R.p);
    const plainJson = JSON.stringify(await kernel.buildEnvelope({ topic: JSON.parse(JSON.stringify(later)).topic, message: body, seq: 60, identity: author, sign: true, ts: heldTs + 10 }));
    const refJson = JSON.stringify(later);
    const later2 = await kernel.buildEnvelope({ topic: later.topic, message: body, seq: 62, identity: author, sign: true, ts: heldTs + 90 });
    const req2 = await reqFor(later2, author, tHex, heldTs + 91);
    const probeOf = () => { const out = []; const r0 = pam._route.bind(pam); for (const f of pam._writeFlights.values()) f.deadline = 0; pam._route = (to, type, payload) => { out.push({ type, payload }); return true; }; pam._flightSweep(); pam._route = r0; return out.find((x) => x.type === PT.RECEIPTPROBE)?.payload; };
    const entries = () => [...pam._writeFlights.values()].flatMap((f) => [...f.entries.values()]);
    // plain, then a refresh
    pam._writeFlights = new Map();
    const a1 = pam._flightOpen(tid, rootHex, PT.PUB, { topicId: tHex, json: plainJson });
    const a2 = pam._flightOpen(tid, rootHex, PT.PUB, { topicId: tHex, json: refJson, refreshReq: laterReq });
    check('plain then refresh: one entry, now the REFRESH\'s payload', entries().length === 1 && entries()[0].payload.json === refJson && entries()[0].payload.refreshReq?.opId === laterReq.opId);
    check('under a NEW attempt, so a late receipt for the plain publish no longer binds', a1.attemptId !== a2.attemptId && entries()[0].attemptId === a2.attemptId, JSON.stringify([a1.attemptId, a2.attemptId]));
    { const pr = probeOf(); check('and its probe names the request: ts and opId', pr?.ts === laterReq.ts && pr?.opId === laterReq.opId, JSON.stringify(pr)); }
    // a refresh, then a plain repeat
    pam._writeFlights = new Map();
    const b1 = pam._flightOpen(tid, rootHex, PT.PUB, { topicId: tHex, json: refJson, refreshReq: laterReq });
    const b2 = pam._flightOpen(tid, rootHex, PT.PUB, { topicId: tHex, json: plainJson });
    check('refresh then plain repeat: the entry stays the refresh\'s, same attempt', entries().length === 1 && entries()[0].payload.json === refJson && b1.attemptId === b2.attemptId);
    // two refreshes: the later takes over, the earlier never takes it back
    pam._flightOpen(tid, rootHex, PT.PUB, { topicId: tHex, json: JSON.stringify(later2), refreshReq: req2 });
    check('a LATER refresh takes the entry over', entries()[0].payload.json === JSON.stringify(later2));
    pam._flightOpen(tid, rootHex, PT.PUB, { topicId: tHex, json: refJson, refreshReq: laterReq });
    check('an EARLIER refresh does not take it back', entries()[0].payload.json === JSON.stringify(later2));
    pam._writeFlights = new Map();
    // the pending entry
    const pendOf = () => [...pam._pendingPub.values()].find((x) => x.msgId === id);
    pam._pendingPub.clear(); pam.pubsubPublish(tid, refJson, { postHash: id, refreshReq: laterReq }); pam.pubsubPublish(tid, plainJson, { postHash: id });
    check('a plain repeat does not replace a PENDING refresh', pendOf()?.opId === laterReq.opId, JSON.stringify(pendOf() && { o: pendOf().opId }));
    pam.pubsubPublish(tid, JSON.stringify(later2), { postHash: id, refreshReq: req2 });
    check('a later refresh does', pendOf()?.opId === req2.opId);
    pam.pubsubPublish(tid, refJson, { postHash: id, refreshReq: laterReq });
    check('an earlier refresh does not', pendOf()?.opId === req2.opId);
    pam._pendingPub.clear(); pam.pubsubPublish(tid, plainJson, { postHash: id }); pam.pubsubPublish(tid, refJson, { postHash: id, refreshReq: laterReq });
    check('a refresh replaces a pending PLAIN publish', pendOf()?.opId === laterReq.opId);
    pam._pendingPub.clear(); pam._writeFlights = new Map(); }

  // THE FLIGHT'S SIDE: the probe it sends for a refresh names the request; for a plain publish it names none.
  for (const [refresh, label] of [[true, 'a refresh'], [false, 'a plain publish']]) {
    const out = []; const r0 = pam._route.bind(pam); pam._writeFlights = new Map();
    pam._flightOpen(tid, hexOf(R.p), PT.PUB, { topicId: tHex, json: JSON.stringify(later), ...(refresh ? { refreshReq: laterReq } : {}) });
    for (const f of pam._writeFlights.values()) f.deadline = 0;
    pam._route = (to, type, payload) => { out.push({ type, payload }); return true; };
    pam._flightSweep(); pam._route = r0;
    const pr = out.find((x) => x.type === PT.RECEIPTPROBE);
    check(`the flight probes for ${label}`, !!pr, JSON.stringify(out.map((x) => x.type)));
    if (pr) check(`and the probe ${refresh ? 'names the request' : 'names no request'}`, refresh ? (pr.payload.ts === laterReq.ts && pr.payload.opId === laterReq.opId) : (!('ts' in pr.payload) && !('opId' in pr.payload)), JSON.stringify(pr.payload));
    pam._writeFlights = new Map();
  }
}

async function main() {
  console.log('fence_republish_refresh — refresh by name');
  const a = await partA();
  if (a) {
    const { A, author, topic, of, R, n0, k1, kb } = a;
    await A.peer.pub(topic, kb, { signWith: author, refresh: true }); await wait(300);
    // 4.131.0 stands and is not changed here: an author may publish a killed body again, and a
    // publish stamped after the kill is a new publication. A refresh of an id the root does not
    // hold is an ordinary publication, so it does exactly that (fence_republish_after_kill*).
    check('a refresh of a KILLED message is an ordinary publication after a kill: held again', R.role.cacheIds.has(k1) === true);
    check('and delivered once more, as a plain publish after a kill is', of(k1).length === n0 + 1, JSON.stringify({ before: n0, after: of(k1).length }));
    check('with ONE entry held', heldOf(R.role, k1).length === 1);
  }
  await partB();
  await partC();
  await partD();
  await partE();
  console.log(`\nResult: ${passed} passed, ${failed} failed`);
  process.exit(failed === 0 ? 0 : 1);
}
main().catch((e) => { console.error('fence threw:', e); process.exit(2); });
