#!/usr/bin/env node
// fence_bridge_island — 4.162.0. The #council root split of 2026-12-02/03
// (workspace ops/STATE.md 17:17Z–18:50Z): a restarted bridge became an
// island, and both production bridges' fills had stopped (east 10 of 50,
// west 3 of 50, cache 64 of 64, west 14026 nominees refused).
//
//   A. THE RELAY REACHES A BRIDGE'S MESH. CompositeTransport.setSignalRelay
//      keeps the kernel's mesh signal relay and hands it to every sub that
//      has the hook, including one added AFTER it was set (a bridge adds its
//      mesh transport after peer.start()); null clears it; a non-function
//      refuses.
//   B. AN OFFER THAT NEVER LEFT IS NOT THE FAR NODE'S FAILURE. With sendSignal
//      answering false the mesh logs offer-not-sent, retires the attempt at
//      once and reports reason 'not-sent'; the kernel releases the token,
//      counts NO attempt and applies the guard's path backoff. A sendSignal
//      that answers nothing (every other transport) behaves as before.
//   C. EXHAUSTED CANDIDATES DO NOT BLOCK THE FILL. A cache full of candidates
//      that used their four attempts makes room for a new nominee by evicting
//      the oldest exhausted one; one still on its schedule is never evicted;
//      the fill then dials and admits the reachable candidate.
//   D. EXHAUSTION IS NOT FOR EVER. expiryRefill is on for every armed peer
//      (it was tied to NO_PATH_DEFER): an exhausted identity is allowed again
//      one refill window later.
//
// Before the fix (4.160.0, run 2026-12-03): A1, A2, C2, C3 failed.
// Mutants (each run by hand 2026-12-03): see the manifest note.
import { readFileSync } from 'node:fs';
import { AxonaPeer }                from '../src/dht/AxonaPeer.js';
import { AxonaDomain }              from '../src/dht/AxonaDomain.js';
import { NeuronNode }               from '../src/dht/NeuronNode.js';
import { Synapse }                  from '../src/dht/Synapse.js';
import { DeadPeers }                from '../src/dht/DeadPeers.js';
import { SimNetwork, simTransport } from '../src/transport/sim/index.js';
import { createNodeIdentity }       from '../src/identity/index.js';
import { fromHex, toHex, clz264 }   from '../src/utils/hexid.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise(r => setTimeout(r, ms));
const J = (v) => JSON.stringify(v, (k, x) => (typeof x === 'bigint' ? x.toString(16).slice(0, 8) : x));
const ARMED = { synaptomeMaintain: { kNear: 5, maxPerTick: 3, kCache: 8, pPending: 2, directoryMs: 1000 }, attemptGuard: {}, admissionGate: { kNear: 5, sparseFloor: 2, closeGraceMs: 60000 } };

/**
 * A real AxonaPeer on a sim transport. `wrap` adds a Proxy that can stand in
 * for the web transport's surfaces: connectViaRelay (held tokens), an
 * openConnection override, requestPeerIntroductions, onPeerList, mayDial, send.
 */
async function makePeer(net, domain, lat, lng, opts = {}, wrap = false, pre = {}) {
  const id = await createNodeIdentity({ lat, lng });
  const sim = simTransport({ network: net, identity: id, heartbeatMs: 0 });
  await sim.start(id.id);
  const ctl = { boundCb: null, negCb: null, connected: null, relay: [], relayReturn: null, openOverride: null, opens: [], introductions: null, peerListCb: null, wantPeerList: false, mayDial: null, sendOverride: null, ...pre };
  const transport = !wrap ? sim : new Proxy(sim, {
    get(target, prop, recv) {
      if (prop === 'onPeerBound') return (h) => { ctl.boundCb = h; return target.onPeerBound(h); };
      if (prop === 'onNegotiationFailed') return (h) => { ctl.negCb = h; return () => { ctl.negCb = null; }; };
      if (prop === 'isConnected') return (x) => (ctl.connected == null ? target.isConnected(x) : ctl.connected);
      if (prop === 'connectViaRelay') return ctl.relayReturn == null ? undefined : (hex) => { ctl.relay.push(hex); return typeof ctl.relayReturn === 'function' ? ctl.relayReturn(hex) : ctl.relayReturn; };
      if (prop === 'openConnection') return async (x) => { ctl.opens.push(x); return ctl.openOverride != null ? ctl.openOverride(x) : target.openConnection(x); };
      if (prop === 'requestPeerIntroductions') return ctl.introductions == null ? undefined : () => ctl.introductions();
      if (prop === 'onPeerList') return !ctl.wantPeerList ? undefined : (h) => { ctl.peerListCb = h; return () => { ctl.peerListCb = null; }; };
      if (prop === 'mayDial') return ctl.mayDial == null ? undefined : () => ctl.mayDial;
      if (prop === 'send' && ctl.sendOverride) return ctl.sendOverride;
      const v = Reflect.get(target, prop, recv);
      return typeof v === 'function' ? v.bind(target) : v;
    },
  });
  const node = new NeuronNode({ id: fromHex(id.id), lat, lng });
  node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport, ...opts });
  if (opts.admissionGate) peer._requireAxonaManager('fence');
  await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }   // the fence drives the tick
  const logs = []; const ol = peer._emitLog.bind(peer); peer._emitLog = (l, m, c) => { logs.push([m, c]); return ol(l, m, c); };
  return { peer, id, transport, sim, node, big: fromHex(id.id), hex: id.id, ctl, logs };
}
function craft(rec, xorSeed, weight = 0.5) {
  const id = rec.big ^ xorSeed;
  const syn = new Synapse({ peerId: id, latencyMs: 50, stratum: clz264(rec.big ^ id) });
  syn.weight = weight; syn.inertia = 0; syn._addedBy = 'crafted';
  rec.node.synaptome.set(id, syn);
  return id;
}
const stranger = (self, seed) => self ^ (1n << BigInt(seed));
const logCount = (logs, m) => logs.filter(([x]) => x === m).length;
const tick = async (rec) => { rec.peer._deficitBackoff?.reset(); return rec.peer._maintainSynaptome(); };

import { CompositeTransport } from '../src/transport/web/composite.js';
import { MeshManager } from '../src/transport/web/mesh.js';
import { AttemptGuard } from '../src/dht/attemptGuard.js';

(async () => {
  console.log('fence_bridge_island: a bridge signals its own dials, and a fill that always recovers (4.162.0)');
  const domain = new AxonaDomain();
  const net = new SimNetwork();

  // ── A. D2: the mesh signal relay reaches a bridge's mesh transport ─────
  {
    const comp = new CompositeTransport({ localNodeId: 1n, transports: [] });
    let got = null;
    const meshSub = { setSignalRelay: (fn) => { got = fn; }, onRequest() {}, onNotification() {} };
    check('A1 a composite exposes setSignalRelay (AxonaPeer.start() registers its relay only if the transport has it)', typeof comp.setSignalRelay === 'function');
    try { comp.setSignalRelay?.(() => true); comp.addSubtransport(meshSub); } catch (e) { got = 'threw ' + e.message; }
    check('A2 a relay set BEFORE the mesh transport is added still reaches it (the bridge adds its mesh after peer.start())', typeof got === 'function', String(got));
    let got2 = 'unset';
    const early = { setSignalRelay: (fn) => { got2 = fn; }, onRequest() {}, onNotification() {} };
    const comp2 = new CompositeTransport({ localNodeId: 2n, transports: [] });
    comp2.addSubtransport(early); comp2.addSubtransport({ onRequest() {}, onNotification() {} });
    const sink = () => true;
    comp2.setSignalRelay(sink);
    check('A3 a relay set AFTER the subs exist reaches the sub that has the hook; a sub without it is skipped', got2 === sink);
    comp2.setSignalRelay(null);
    check('A4 null clears it on the subs', got2 === null);
    let threw = false; try { comp2.setSignalRelay(42); } catch { threw = true; }
    check('A5 a non-function refuses', threw);
    const src = readFileSync(new URL('../src/dht/AxonaPeer.js', import.meta.url), 'utf8');
    check('A6 the kernel still registers its relay through transport.setSignalRelay at start', /relayTransport\.setSignalRelay\(\(toHexId, signal\) => this\._relaySignalSink\(toHexId, signal\)\)/.test(src));
  }

  // ── B. an offer that never left ────────────────────────────────────────
  {
    class FakeDC { constructor() { this.readyState = 'connecting'; } send() {} close() {} }
    class FakePC { constructor() { this.connectionState = 'new'; this.iceConnectionState = 'new'; } createDataChannel() { return new FakeDC(); } async createOffer() { return { type: 'offer', sdp: 'v=0' }; } async setLocalDescription() {} async setRemoteDescription() {} async addIceCandidate() {} async getStats() { return new Map(); } close() { this.connectionState = 'closed'; queueMicrotask(() => { try { this.onconnectionstatechange?.(); } catch {} }); } }
    const savedPC = globalThis.RTCPeerConnection; globalThis.RTCPeerConnection = FakePC;
    const logs = []; const failures = [];
    const mesh = new MeshManager({ sendSignal: () => false, log: (ev, d) => logs.push([ev, d]), ledger: { closeEscalateMs: 0 } });
    mesh.onNegotiationFailed((peerId, reason) => failures.push({ peerId, reason }));
    const target = '89' + 'ab'.repeat(32);
    await mesh._initiateTo(target); await wait(5);
    check('B1 sendSignal answered false: offer-not-sent logged, no offer-sent, the attempt is gone at once', logs.some(([e]) => e === 'offer-not-sent') && !logs.some(([e]) => e === 'offer-sent') && !mesh._peers.has(target));
    check('B2 the failure is reported with reason not-sent (no 30 s deadline)', failures.length === 1 && failures[0].reason === 'not-sent', J(failures));
    const logs2 = []; const mesh2 = new MeshManager({ sendSignal: () => undefined, log: (ev, d) => logs2.push([ev, d]), ledger: { closeEscalateMs: 0 } });
    await mesh2._initiateTo(target); await wait(5);
    check('B3 a sendSignal that answers nothing behaves as before: offer-sent, attempt standing', logs2.some(([e]) => e === 'offer-sent') && mesh2._peers.has(target));
    mesh.dispose(); mesh2.dispose(); globalThis.RTCPeerConnection = savedPC;
    const g = new AttemptGuard();
    const idB = BigInt('0x' + target);
    const k = g.begin(idB, 1000); g.release(idB, k); const cool = g.deferPath(idB, 1000, { jitter: false });
    check('B4 the kernel side: release + deferPath counts NO attempt, is not exhaustion, and holds allow() for the path cooldown only', g.attemptsOf(idB) === 0 && g.expiredOf(idB) === false && cool === 30000 && g.allow(idB, 2000) === false && g.allow(idB, 31001) === true);
    const ap = readFileSync(new URL('../src/dht/AxonaPeer.js', import.meta.url), 'utf8');
    const blk = ap.slice(ap.indexOf("if (reason === 'not-sent' && !open) {"), ap.indexOf("if (reason === 'rejected' && !open) {"));
    check('B5 the not-sent branch releases the token, defers by path, and returns before any attempt is ended', /_attemptGuard\?\.release\?\.\(peerBig\)/.test(blk) && /_attemptGuard\?\.deferPath\?\.\(peerBig\)/.test(blk) && /return;/.test(blk) && !/\.end\(/.test(blk));
    const ix = readFileSync(new URL('../src/transport/web/index.js', import.meta.url), 'utf8');
    check('B6 the web transport answers false when it drops a signal for want of any path', /log\('signal-drop-no-bridge', \{ to: toPeerId \}\);\s*trace\('dropped'\);[\s\S]{0,400}return false;/.test(ix));
    // B7–B9 (Aster a14617db): the REAL web transport, a fake socket. A send
    // that THROWS is a confirmed local failure and must answer false too.
    {
      const { webTransport } = await import('../src/transport/web/index.js');
      class FakeWS {
        constructor() { this.sent = []; this._l = new Map(); this.readyState = 0; queueMicrotask(() => { this.readyState = 1; this._fire('open'); }); }
        addEventListener(t, h) { if (!this._l.has(t)) this._l.set(t, new Set()); this._l.get(t).add(h); }
        send(d) { this.sent.push(d); }
        close() { this.readyState = 3; this._fire('close'); }
        _fire(t, ev = {}) { for (const h of this._l.get(t) ?? []) { try { h(ev); } catch {} } }
      }
      const idn = await createNodeIdentity({ lat: 40.71, lng: -74.0 });
      const tlog = [];
      const wt = webTransport({ bridgeUrl: 'wss://test.example', identity: idn, WebSocketImpl: FakeWS, handshakeTimeoutMs: 300, reconnect: false, log: (e, c) => tlog.push([e, c]) });
      wt.start().catch(() => {});
      await new Promise((r) => setTimeout(r, 10));
      const far = 'ab'.repeat(33);
      const offer = { kind: 'sdp-offer', sdp: 'v=0', attempt: 1 };
      const n0 = wt.socket.sent.length;
      const okRet = wt.mesh._sendSignal(far, offer);
      check('B7 an offer the socket accepts: a signal frame leaves and the answer is NOT false (legacy contract kept)', okRet !== false && wt.socket.sent.length === n0 + 1 && JSON.parse(wt.socket.sent[n0]).type === 'signal');
      wt.socket.send = () => { throw new Error('boom'); };
      const thrown = wt.mesh._sendSignal(far, offer);
      check('B8 a bridge send that THROWS answers false and logs signal-send-failed (the mesh then retires it not-sent: B1, B2; no attempt charged: B4)', thrown === false && tlog.some(([e]) => e === 'signal-send-failed'), String(thrown));
      wt.socket.close();
      await new Promise((r) => setTimeout(r, 10));
      const closed = wt.mesh._sendSignal(far, offer);
      check('B9 with the socket closed the same call answers false and logs signal-drop-no-bridge', closed === false && tlog.some(([e]) => e === 'signal-drop-no-bridge'), String(closed));
      try { await wt.stop?.(); } catch {}
    }
  }

  // ── C. D3: exhausted candidates must not block the fill for ever ───────
  {
    const f = await makePeer(net, domain, 7, 7, ARMED, true);
    const q = await makePeer(net, domain, 7.2, 7.2, ARMED);
    f.node._maxSynaptome = 20;
    f.peer.findKClosest = async () => [f.big];
    const g = f.peer._attemptGuard;
    const dead = Array.from({ length: 8 }, (_, i) => stranger(f.big, 150 + i));   // kCache = 8 in ARMED
    for (const c of dead) { f.peer._nominateCandidate(c, 'near'); for (let i = 0; i < 4; i++) { const k = g.begin(c); g.end(c, false, Date.now(), k); } }
    check('C1 setup: the cache is full (8 of 8) of candidates that exhausted their 4 attempts', f.peer._fillCache.size === 8 && dead.every(c => g.expiredOf(c) === true));
    const took = f.peer._nominateCandidate(q.big, 'directory');
    check('C2 a NEW, reachable candidate is still nominated (an exhausted one makes room)', took === true && f.peer._fillCache.has(q.big), `nominate returned ${took}; refusedFull ${f.peer._fillStats.nominateRefusedFull}`);
    let dialed = 0;
    for (let i = 0; i < 6; i++) { dialed += await tick(f); await wait(20); }
    check('C3 within six ticks the fill dials the reachable candidate and admits it', dialed >= 1 && f.node.synaptome.has(q.big), `dialed ${dialed}; state ${f.peer._fillLast?.state}; cache ${f.peer._fillCache.size}`);
    check('C4 exactly one exhausted candidate was evicted for it, and it is counted', f.peer._fillStats.evictedExhausted === 1 && dead.filter(c => f.peer._fillCache.has(c)).length === 7, J(f.peer._fillStats));
    // a full cache of candidates that are NOT exhausted still refuses
    const h = await makePeer(net, domain, 8, 8, ARMED, true);
    h.node._maxSynaptome = 20;
    const gh = h.peer._attemptGuard;
    const live = Array.from({ length: 8 }, (_, i) => stranger(h.big, 170 + i));
    for (const c of live) { h.peer._nominateCandidate(c, 'near'); const k = gh.begin(c); gh.end(c, false, Date.now(), k); }   // one failed attempt: on its schedule, not exhausted
    const took2 = h.peer._nominateCandidate(stranger(h.big, 190), 'near');
    check('C5 a candidate still on its schedule is never evicted: the full cache refuses, as before', took2 === false && h.peer._fillStats.nominateRefusedFull === 1 && live.every(c => h.peer._fillCache.has(c)));
    // ── D. exhaustion is not for ever ─────────────────────────────────────
    check('D1 expiryRefill is on for an armed peer without NO_PATH_DEFER', h.peer._attemptGuard.expiryRefill === true && h.peer._domain?.NO_PATH_DEFER !== true);
    const gd = new AttemptGuard(); gd.expiryRefill = true;
    const x = stranger(h.big, 200);
    for (let i = 0; i < 4; i++) { const k = gd.begin(x, 1000); gd.end(x, false, 1000, k); }
    check('D2 an exhausted identity is refused inside the refill window and allowed after it', gd.expiredOf(x) === true && gd.allow(x, 1000 + 59000) === false && gd.allow(x, 1000 + 60001) === true);
    await h.peer.stop().catch(() => {});
    await f.peer.stop().catch(() => {}); await q.peer.stop().catch(() => {});
  }

  console.log(`\nfence_bridge_island: ${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})().catch((e) => { console.error(e); process.exit(1); });
