// =====================================================================
// fence_connect_gate_non_bridge.mjs — a bridge is not the mesh.
//
// WHY THIS EXISTS (Howard, #axona.dev 0abf4479, 2027-01-01): connect()'s
// reachability gate (GH #46: "reached the bridge and nothing else") read
// transport.meshBoundCount(), and that count includes the bridge's own WebRTC
// channel. The gate read 1 the moment that channel bound, so connect()
// returned a node whose only link was its bridge, with allowBridgeOnly false.
// A just-joined node then issued its subscribes over a one-entry table.
//
// What it fences:
//   1. REAL web transport: with a bridge id (region 0xff) and one ordinary id
//      bound, meshBoundCount() reads 2 and meshPeerBoundCount() reads 1; with
//      only the bridge bound they read 1 and 0.
//   2. Only the bridge's channel is bound, allowBridgeOnly false: connect()
//      waits the deadline out and throws MESH_UNREACHABLE.
//   3. Only the bridge's channel is bound, allowBridgeOnly true: connect()
//      resolves AT ONCE (the 2026-08-07 bypass is kept) and is marked
//      initialBridgeOnly, which it was not while the bridge's channel counted.
//   4. An ordinary peer already bound passes at once, not bridge-only, with or
//      without the option; one that binds inside the deadline resolves
//      connect() on that bind.
//   5. A transport that does not offer meshPeerBoundCount is read as before.
//   6. ready:false measures nothing: no wait, and ZERO reads of either count.
//   Times are taken with ready { minPeers: 0 }, so peer.ready() resolves at
//   its first look and what is measured is the gate's wait alone.
//
// Run: node test/fence_connect_gate_non_bridge.mjs
// =====================================================================
import { connect }               from '../src/connect.js';
import { MeshUnreachableError }  from '../src/errors.js';
import { webTransport }          from '../src/transport/web/index.js';
import { createNodeIdentity }    from '../src/identity/index.js';
import { sealByOwnMethods }      from './lib/testCapability.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const tick = async (ms = 0) => { await new Promise(r => queueMicrotask(r)); await new Promise(r => setTimeout(r, ms)); };

class FakeWebSocket {
  constructor(url) { this.url = url; this.sent = []; this._l = new Map(); this.readyState = 0; queueMicrotask(() => { this.readyState = 1; this._fire('open'); }); }
  addEventListener(t, h) { if (!this._l.has(t)) this._l.set(t, new Set()); this._l.get(t).add(h); }
  send(d) { if (this.readyState !== 1) throw new Error('socket not open'); this.sent.push(d); }
  close() { this.readyState = 3; this._fire('close'); }
  _fire(t, ev = {}) { const s = this._l.get(t); if (s) for (const h of s) { try { h(ev); } catch {} } }
}

// A 264-bit id in region `top` (the top byte).
const idIn = (top, low = 0x1234n) => (BigInt(top) << 256n) | low;
const BRIDGE = idIn(0xff, 0x51n);
const PEER   = idIn(0x89, 0x77n);

// Stub transport for the gate cases. `bridgeBound` and `peerBound` are the two
// counts the real transport derives from one list. `peerBindAfterMs` binds a
// non-bridge peer later and fires the bind listeners, as DTLS completion does.
// `reads` counts every call to either count, for the ready:false case.
function stubTransport({ bridgeBound = 1, peerBound = 0, peerBindAfterMs = null, withPeerCount = true } = {}) {
  const t = {
    stopped: 0, bridgeBound, peerBound, reads: 0, listeners: new Set(),
    meshBoundCount() { t.reads++; return t.bridgeBound + t.peerBound; },
    async start() {}, async stop() { t.stopped++; },
    openConnection: async () => false, closeConnection: async () => {},
    isConnected: () => false, boundPeers: () => [], getLatency: () => 0, nodeIdFor: () => null,
    async send() { return null; }, async notify() {},
    onRequest() {}, onNotification() {}, onPeerDied() {},
    onPeerBound(cb) { t.listeners.add(cb); return () => t.listeners.delete(cb); },
    deliverMeshSignal() {},
  };
  if (withPeerCount) t.meshPeerBoundCount = () => { t.reads++; return t.peerBound; };
  if (peerBindAfterMs != null) setTimeout(() => { t.peerBound = 1; for (const cb of [...t.listeners]) { try { cb(PEER); } catch {} } }, peerBindAfterMs);
  return sealByOwnMethods(t);
}

const LOC = { lat: 40.71, lng: -74.0 };
// EARLY READINESS (Aster 674e60a5): minPeers 0 makes peer.ready() resolve at
// its first look, so every time measured below is the GATE's own wait and
// nothing of ready()'s.
const READY = { minPeers: 0, timeoutMs: 600, stableMs: 100, pollMs: 25 };
const FAST = 200;                       // "at once": well under the 600 ms deadline

(async () => {
  console.log('fence_connect_gate_non_bridge: a bound bridge channel does not satisfy connect()\'s mesh gate');

  // 1. The REAL transport's two counts.
  {
    const id = await createNodeIdentity({ lat: 40.71, lng: -74.0 });
    const t = webTransport({ bridgeUrl: 'wss://test.example', identity: id, WebSocketImpl: FakeWebSocket, handshakeTimeoutMs: 300 });
    check('1 the web transport offers meshPeerBoundCount', typeof t.meshPeerBoundCount === 'function');
    check('1 setup: the transport exposes its webrtc layer', !!t.webrtc && typeof t.webrtc.boundPeers === 'function');
    const real = t.webrtc?.boundPeers;
    if (t.webrtc) t.webrtc.boundPeers = () => [BRIDGE];
    check('1 only the bridge bound: meshBoundCount 1, meshPeerBoundCount 0',
      t.meshBoundCount() === 1 && t.meshPeerBoundCount?.() === 0, `${t.meshBoundCount()} / ${t.meshPeerBoundCount?.()}`);
    if (t.webrtc) t.webrtc.boundPeers = () => [BRIDGE, PEER];
    check('1 bridge and one peer bound: meshBoundCount 2, meshPeerBoundCount 1',
      t.meshBoundCount() === 2 && t.meshPeerBoundCount?.() === 1, `${t.meshBoundCount()} / ${t.meshPeerBoundCount?.()}`);
    if (t.webrtc) t.webrtc.boundPeers = () => [PEER];
    check('1 one peer and no bridge: both read 1', t.meshBoundCount() === 1 && t.meshPeerBoundCount?.() === 1);
    if (t.webrtc && real) t.webrtc.boundPeers = real;
    try { await t.stop(); } catch { /* never started */ }
  }

  // 2. Only the bridge bound, no option: wait the deadline, then throw.
  {
    const tr = stubTransport({ bridgeBound: 1, peerBound: 0 });
    const t0 = Date.now(); let threw = null, res = null;
    try { res = await connect({ location: LOC, author: false, transport: tr, ready: READY }); } catch (e) { threw = e; }
    const ms = Date.now() - t0;
    check('2 only the bridge bound: connect() throws', !!threw, res ? 'it resolved' : '');
    check('2 the error is MESH_UNREACHABLE', threw instanceof MeshUnreachableError && threw?.code === 'MESH_UNREACHABLE', String(threw?.code));
    check('2 it waited the deadline out', ms >= READY.timeoutMs - 60, `${ms} ms`);
    check('2 what was built is torn down', tr.stopped >= 1, `stopped ${tr.stopped}`);
    try { await res?.disconnect?.(); } catch {}
  }

  // 3. Only the bridge bound, allowBridgeOnly: the 2026-08-07 bypass holds.
  // It resolves AT ONCE, and is marked bridge-only: the bridge's channel being
  // bound does not make it read as meshed.
  {
    const tr = stubTransport({ bridgeBound: 1, peerBound: 0 });
    const t0 = Date.now(); let threw = null, res = null;
    try { res = await connect({ location: LOC, author: false, transport: tr, ready: READY, allowBridgeOnly: true }); } catch (e) { threw = e; }
    const ms = Date.now() - t0;
    check('3 allowBridgeOnly: connect() resolves', !threw && !!res, String(threw?.message));
    check('3 at once: the bind wait is bypassed', ms < FAST, `${ms} ms`);
    check('3 status.initialBridgeOnly is true with only the bridge bound', res?.status?.initialBridgeOnly === true, String(res?.status?.initialBridgeOnly));
    check('3 the node is not torn down', tr.stopped === 0, `stopped ${tr.stopped}`);
    try { await res?.disconnect?.(); } catch {}
  }

  // 4. An ordinary peer. Already bound: passes at once, not bridge-only, with
  // or without the option. Binding inside the deadline, no option: resolves on
  // that bind, before the deadline.
  for (const allow of [false, true]) {
    const tr = stubTransport({ bridgeBound: 1, peerBound: 1 });
    const t0 = Date.now(); let threw = null, res = null;
    try { res = await connect({ location: LOC, author: false, transport: tr, ready: READY, allowBridgeOnly: allow }); } catch (e) { threw = e; }
    const ms = Date.now() - t0;
    check(`4 allowBridgeOnly ${allow}: a bound ordinary peer passes at once`, !threw && !!res && ms < FAST, `${ms} ms ${threw?.message ?? ''}`);
    check(`4 allowBridgeOnly ${allow}: not marked bridge-only`, res?.status?.initialBridgeOnly === false, String(res?.status?.initialBridgeOnly));
    try { await res?.disconnect?.(); } catch {}
  }
  {
    const tr = stubTransport({ bridgeBound: 1, peerBound: 0, peerBindAfterMs: 200 });
    const t0 = Date.now(); let threw = null, res = null;
    try { res = await connect({ location: LOC, author: false, transport: tr, ready: READY }); } catch (e) { threw = e; }
    const ms = Date.now() - t0;
    check('4 a peer binding inside the deadline: resolves', !threw && !!res, String(threw?.message));
    check('4 on the bind, not at the deadline', ms >= 170 && ms < READY.timeoutMs - 60, `${ms} ms`);
    check('4 not marked bridge-only', res?.status?.initialBridgeOnly === false, String(res?.status?.initialBridgeOnly));
    try { await res?.disconnect?.(); } catch {}
  }

  // 5. A transport without meshPeerBoundCount is read as before.
  {
    const tr = stubTransport({ bridgeBound: 1, peerBound: 0, withPeerCount: false });
    const t0 = Date.now(); let threw = null, res = null;
    try { res = await connect({ location: LOC, author: false, transport: tr, ready: READY }); } catch (e) { threw = e; }
    check('5 no meshPeerBoundCount: meshBoundCount 1 still passes at once, not bridge-only',
      !threw && !!res && Date.now() - t0 < FAST && res?.status?.initialBridgeOnly === false, String(threw?.message ?? res?.status?.initialBridgeOnly));
    try { await res?.disconnect?.(); } catch {}
  }

  // 6. ready:false measures NOTHING: no wait, no throw, and neither count is
  // read even once.
  {
    const tr = stubTransport({ bridgeBound: 1, peerBound: 0 });
    const t0 = Date.now(); let threw = null, res = null;
    try { res = await connect({ location: LOC, author: false, transport: tr, ready: false }); } catch (e) { threw = e; }
    check('6 ready:false: no wait and no throw', !threw && !!res && Date.now() - t0 < FAST, String(threw?.message));
    check('6 ready:false: zero reads of either count', tr.reads === 0, `reads ${tr.reads}`);
    try { await res?.disconnect?.(); } catch {}
  }

  await tick(50);
  console.log(`\nfence_connect_gate_non_bridge: ${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})();
