// =====================================================================
// fence_transport_stop_twice.mjs — a transport stopped twice is stopped once.
//
// WHY THIS EXISTS: since fix/stopped-manager-serves-r2, AxonaPeer.stop()
// stops the peer's transport (a stopped peer is not a neighbour). Hosts that
// already stopped the transport themselves after peer.stop() now stop it
// TWICE: the bridge's node wrapper stops its uplink, then the peer (which now
// stops the composite the uplink sits in), then the browser-facing transport.
// That is only safe if a second stop() is a no-op on the real transports.
// Council 0fa002fc claimed the suite showed it; d7bbe0f1 withdrew the claim.
// This is the test that was missing.
//
// What it fences:
//   1. CompositeTransport: stop() twice stops each sub-transport once.
//   2. webTransport on a fake socket: stop() twice does not throw, closes the
//      socket once, and schedules no reconnect afterwards.
//   3. A sub-transport stopped by its owner BEFORE the composite that holds it
//      (the bridge's order: uplink first, then the composite): no throw, and
//      the other subs are still stopped.
//   The peer-level case (peer.stop() then transport.stop() on the sim
//   transport) is the disconnect arm of smoke_interloper_convergence scene C.
//
// Run: node test/fence_transport_stop_twice.mjs
// =====================================================================
import { webTransport }        from '../src/transport/web/index.js';
import { CompositeTransport }  from '../src/transport/web/composite.js';
import { createNodeIdentity }  from '../src/identity/index.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const tick = async (ms = 0) => { await new Promise(r => queueMicrotask(r)); await new Promise(r => setTimeout(r, ms)); };

class FakeWebSocket {
  static made = 0;
  constructor(url) {
    FakeWebSocket.made++;
    this.url = url; this.sent = []; this.closes = 0; this._listeners = new Map(); this.readyState = 0;
    queueMicrotask(() => { this.readyState = 1; this._fire('open'); });
  }
  addEventListener(type, handler) {
    if (!this._listeners.has(type)) this._listeners.set(type, new Set());
    this._listeners.get(type).add(handler);
  }
  send(data) { if (this.readyState !== 1) throw new Error('socket not open'); this.sent.push(data); }
  close() { this.closes++; this.readyState = 3; this._fire('close'); }
  _fire(type, ev = {}) { const s = this._listeners.get(type); if (s) for (const h of s) { try { h(ev); } catch {} } }
}

// A sub-transport that counts. It throws on a stop it was not started for, so
// a composite that forwarded a second stop would be caught, not absorbed.
const sub = (name, { tolerant = false } = {}) => {
  const s = {
    name, starts: 0, stops: 0, started: false,
    async start() { s.starts++; s.started = true; },
    async stop() { s.stops++; if (!s.started) { if (tolerant) return; throw new Error(`${name}: stop() while not started`); } s.started = false; },
    isConnected: () => false, getConnectedPeers: () => [],
    onPeerBound: () => () => {}, onPeerDied: () => () => {}, onPeerList: () => () => {}, onNegotiationFailed: () => () => {},
    onMessage: () => () => {}, setMessageHandler() {}, registerHandler() {},
  };
  return s;
};

(async () => {
  console.log('fence_transport_stop_twice: a second stop() is a no-op on the real transports');
  const id = await createNodeIdentity({ lat: 40.71, lng: -74.0 });

  // 1. Composite: each sub stopped once across two stops.
  {
    const c = new CompositeTransport({ localNodeId: BigInt('0x' + id.id), log: () => {} });
    const a = sub('a'), b = sub('b');
    c.addSubtransport(a); c.addSubtransport(b);
    await c.start(BigInt('0x' + id.id));
    let threw = null;
    try { await c.stop(); await c.stop(); } catch (e) { threw = e; }
    check('1 composite.stop() twice does not throw', threw === null, String(threw?.message));
    check('1 each sub-transport was stopped exactly once', a.stops === 1 && b.stops === 1, `a ${a.stops}, b ${b.stops}`);
  }

  // 3. The bridge's order: a sub stopped by its owner first, then the composite.
  // The real uplink is a webTransport, whose second stop is harmless (check 2),
  // so the model here is a sub that tolerates it.
  {
    const c = new CompositeTransport({ localNodeId: BigInt('0x' + id.id), log: () => {} });
    const uplink = sub('uplink', { tolerant: true }), browser = sub('browser');
    c.addSubtransport(uplink); c.addSubtransport(browser);
    await c.start(BigInt('0x' + id.id));
    let threw = null;
    try {
      await uplink.stop();          // the wrapper stops the uplink itself
      await c.stop();               // then peer.stop() stops the composite
    } catch (e) { threw = e; }
    check('3 owner stops a sub, then the composite stops: no throw', threw === null, String(threw?.message));
    check('3 the composite stopped its other sub-transport once', browser.stops === 1, `browser stops ${browser.stops}`);
  }

  // 3b. REPORTED, not asserted (council): composite.stop() forwards stop() to
  // every sub in order and does not catch. A sub that THROWS on a second stop
  // ends the loop: subs after it are not stopped and the composite still reads
  // started. No transport in this repository throws there; a host's own
  // sub-transport could.
  {
    const c = new CompositeTransport({ localNodeId: BigInt('0x' + id.id), log: () => {} });
    const first = sub('first'), second = sub('second');
    c.addSubtransport(first); c.addSubtransport(second);
    await c.start(BigInt('0x' + id.id));
    await first.stop();
    let threw = null;
    try { await c.stop(); } catch (e) { threw = e; }
    console.log(`    · 3b a sub that throws on its second stop, listed first: composite.stop() ${threw ? 'threw' : 'did not throw'}; the sub after it was stopped ${second.stops} time(s)`);
  }

  // 2. webTransport on a fake socket.
  {
    const before = FakeWebSocket.made;
    const t = webTransport({ bridgeUrl: 'wss://test.example', identity: id, WebSocketImpl: FakeWebSocket, handshakeTimeoutMs: 300 });
    const startP = t.start().catch(() => {});
    await tick();
    const sock = t.socket;
    check('2 setup: one socket opened', FakeWebSocket.made === before + 1 && !!sock);
    let threw = null;
    try { await t.stop(); await t.stop(); } catch (e) { threw = e; }
    await startP;
    check('2 webTransport.stop() twice does not throw', threw === null, String(threw?.message));
    check('2 the socket was closed exactly once', sock?.closes === 1, `closes ${sock?.closes}`);
    await tick(1500);               // longer than the first reconnect backoff
    check('2 no reconnect after stop: no further socket was opened', FakeWebSocket.made === before + 1, `sockets ${FakeWebSocket.made - before}`);
  }

  console.log(`\nfence_transport_stop_twice: ${passed} passed, ${failed} failed`);
  process.exit(failed === 0 ? 0 : 1);
})();
