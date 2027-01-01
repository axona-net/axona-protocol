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

  // 3b. A SUB THAT WILL NOT STOP (Aster d1fb2fad). Before r5 composite.stop()
  // had no catch: a sub that threw ended the loop, the subs after it were never
  // stopped, and the composite still read started. Required now: every sub is
  // attempted; the first error is rethrown; the failed sub is retained and
  // retried; while closure is incomplete the composite routes nothing and
  // refuses start(); a retry throws until the remaining stop succeeds, and only
  // then does the composite read stopped.
  {
    const c = new CompositeTransport({ localNodeId: BigInt('0x' + id.id), log: () => {} });
    const stuck = sub('stuck'), after = sub('after');
    let willStop = false;
    const realStop = stuck.stop;
    stuck.stop = async () => { stuck.stops++; if (!willStop) throw new Error('stuck: will not stop'); stuck.started = false; };
    stuck.ownsPeer = (n) => n === 123n;               // it would still route to this sub if routing were not gated
    c.addSubtransport(stuck); c.addSubtransport(after);
    await c.start(BigInt('0x' + id.id));
    check('3b control: before the stop the composite routes 123n to that sub', c._routeFor(123n) === stuck);
    let e1 = null; try { await c.stop(); } catch (e) { e1 = e; }
    check('3b the first stop() rethrows the failing sub\'s error', e1?.message === 'stuck: will not stop', String(e1?.message));
    check('3b the sub AFTER the failing one was still stopped, once', after.stops === 1, `after stops ${after.stops}`);
    check('3b closure reads incomplete, not stopped', c.closureIncomplete === true && c._started === false, `incomplete ${c.closureIncomplete}, started ${c._started}`);
    check('3b nothing routes while closure is incomplete', c._routeFor(123n) === null);
    let eStart = null; try { await c.start(BigInt('0x' + id.id)); } catch (e) { eStart = e; }
    check('3b start() is refused while closure is incomplete', /closure incomplete/.test(String(eStart?.message)), String(eStart?.message));
    let e2 = null; try { await c.stop(); } catch (e) { e2 = e; }
    check('3b a retry still throws while the sub still fails (persistent failure)', e2?.message === 'stuck: will not stop', String(e2?.message));
    check('3b the retry attempted only the retained sub', stuck.stops === 2 && after.stops === 1, `stuck ${stuck.stops}, after ${after.stops}`);
    willStop = true;
    let e3 = null; try { await c.stop(); } catch (e) { e3 = e; }
    check('3b once the sub can stop, the retry succeeds and closure is complete', e3 === null && c.closureIncomplete === false, String(e3?.message));
    let e4 = null; try { await c.stop(); } catch (e) { e4 = e; }
    check('3b a stop() after that is a no-op', e4 === null && stuck.stops === 3 && after.stops === 1, `stuck ${stuck.stops}, after ${after.stops}`);
    let e5 = null; try { await c.start(BigInt('0x' + id.id)); } catch (e) { e5 = e; }
    check('3b and the composite can start again', e5 === null && c._started === true, String(e5?.message));
    void realStop;
  }

  // 4. THROUGH closeUrgent (Aster d1fb2fad): persistent failure, then recovery.
  // A started peer whose transport is swapped for a composite holding a sub
  // that will not stop. closeUrgent() must report closed false with the error
  // for as long as the stop fails, and closed true only after it succeeds.
  {
    const { AxonaPeer } = await import('../src/dht/AxonaPeer.js');
    const { AxonaDomain, NeuronNode } = await import('../src/index.js');
    const { simTransport, SimNetwork } = await import('../src/transport/sim/index.js');
    const network = new SimNetwork();
    const ident = await createNodeIdentity({ lat: 38, lng: -77 });
    const real = simTransport({ network, identity: ident, heartbeatMs: 0 });
    await real.start(ident.id);
    const node = new NeuronNode({ id: BigInt('0x' + ident.id), lat: 38, lng: -77 });
    node.transport = real;
    const peer = new AxonaPeer({ domain: new AxonaDomain({ k: 8 }), node, nodeIdentity: ident, transport: real });
    await peer.start();
    const c = new CompositeTransport({ localNodeId: BigInt('0x' + ident.id), log: () => {} });
    const stuck = sub('stuck'); let willStop = false;
    stuck.stop = async () => { stuck.stops++; if (!willStop) throw new Error('stuck: will not stop'); stuck.started = false; };
    const after = sub('after');
    c.addSubtransport(stuck); c.addSubtransport(after);
    await c.start(BigInt('0x' + ident.id));
    peer._transport = c; node.transport = c;          // the substitution: closeUrgent stops whatever the peer holds
    const r1 = await peer.closeUrgent();
    check('4 closeUrgent with a sub that will not stop: closed false, the error carried', r1?.closed === false && /will not stop/.test(String(r1?.closeError)), JSON.stringify(r1));
    check('4 the sub after the failing one was stopped by that first closeUrgent', after.stops === 1, `after stops ${after.stops}`);
    const r2 = await peer.closeUrgent();
    check('4 a second closeUrgent while it still fails: closed false again (not a successful no-op)', r2?.closed === false && /will not stop/.test(String(r2?.closeError)), JSON.stringify(r2));
    willStop = true;
    const r3 = await peer.closeUrgent();
    check('4 once it can stop: closed true', r3?.closed === true && !r3.closeError, JSON.stringify(r3));
    const { readFileSync } = await import('node:fs');
    const peerSrc = readFileSync(new URL('../src/dht/AxonaPeer.js', import.meta.url), 'utf8');
    check('4 keepTransport is not an option of the public stop(): the word is gone from AxonaPeer.js', !/keepTransport/.test(peerSrc));
    const bare = await peer.stop();
    check('4 a bare stop() after a complete close reports closed true', bare === undefined || bare?.closed === true, JSON.stringify(bare));
    try { await real.stop(); } catch { /* */ }
  }

  // 5. OVERLAPPING stop() CALLS SHARE ONE PASS (Aster c9924a53). Before r6 two
  // concurrent stops each walked the subs: the sub was stopped twice and one
  // caller threw "Cannot read properties of null (reading 'size')".
  {
    const mk = () => new CompositeTransport({ localNodeId: BigInt('0x' + id.id), log: () => {} });
    // success held on a promise
    let c = mk(); const slow = sub('slow'); let release; const gate = new Promise(r => { release = r; });
    slow.stop = async () => { slow.stops++; await gate; slow.started = false; };
    c.addSubtransport(slow); await c.start(BigInt('0x' + id.id));
    const p1 = c.stop().then(() => 'ok', e => 'threw ' + e?.message);
    const p2 = c.stop().then(() => 'ok', e => 'threw ' + e?.message);
    release();
    const [o1, o2] = await Promise.all([p1, p2]);
    check('5 two overlapping stops: the sub was stopped once', slow.stops === 1, `stops ${slow.stops}`);
    check('5 both callers got the same outcome (success)', o1 === 'ok' && o2 === 'ok', `${o1} / ${o2}`);
    // failure held on a promise, then a retry
    c = mk(); const bad = sub('bad'); let fail; const gate2 = new Promise((_, rej) => { fail = rej; }); let canStop = false;
    bad.stop = async () => { bad.stops++; if (!canStop) { await gate2; } bad.started = false; };
    c.addSubtransport(bad); await c.start(BigInt('0x' + id.id));
    const q1 = c.stop().then(() => 'ok', e => 'threw ' + e?.message);
    const q2 = c.stop().then(() => 'ok', e => 'threw ' + e?.message);
    fail(new Error('bad: will not stop'));
    const [f1, f2] = await Promise.all([q1, q2]);
    check('5 two overlapping stops that fail: one call to the sub, the same error to both callers', bad.stops === 1 && f1 === 'threw bad: will not stop' && f2 === f1, `stops ${bad.stops}; ${f1} / ${f2}`);
    check('5 closure reads incomplete after the shared failure', c.closureIncomplete === true);
    canStop = true;
    let e = null; try { await c.stop(); } catch (x) { e = x; }
    check('5 a later retry stops the retained sub and completes', e === null && bad.stops === 2 && c.closureIncomplete === false, `e ${e?.message}, stops ${bad.stops}`);
  }

  // 5b. A stop() RE-ENTERED FROM INSIDE A SUB'S stop() (Aster 2a536e8a). On r6
  // the shared promise was assigned only after the pass body had begun, and the
  // body runs synchronously up to its first await: a sub whose stop() called
  // composite.stop() in the same turn found no in-flight pass, started a second
  // one, the sub was stopped twice, and the outer caller threw "Cannot read
  // properties of null (reading 'size')". Required: the shared promise exists
  // before any sub is invoked.
  {
    const mk = () => new CompositeTransport({ localNodeId: BigInt('0x' + id.id), log: () => {} });
    // success
    let c = mk(); const re = sub('re'); let nested = null;
    re.stop = async () => { re.stops++; if (re.stops === 1) nested = c.stop().then(() => 'ok', e => 'threw ' + e?.message); re.started = false; };
    c.addSubtransport(re); await c.start(BigInt('0x' + id.id));
    const outer = await c.stop().then(() => 'ok', e => 'threw ' + e?.message);
    const inner = nested ? await nested : 'never called';
    check('5b a stop() re-entered from a sub\'s stop(): the sub was stopped once', re.stops === 1, `stops ${re.stops}`);
    check('5b the outer and the nested caller both succeed', outer === 'ok' && inner === 'ok', `${outer} / ${inner}`);
    check('5b closure is complete', c.closureIncomplete === false && c._started === false);
    // failure, then a retry
    c = mk(); const rf = sub('rf'); let nestedF = null; let canStop = false;
    rf.stop = async () => { rf.stops++; if (rf.stops === 1) nestedF = c.stop().then(() => 'ok', e => 'threw ' + e?.message); if (!canStop) throw new Error('rf: will not stop'); rf.started = false; };
    c.addSubtransport(rf); await c.start(BigInt('0x' + id.id));
    const outerF = await c.stop().then(() => 'ok', e => 'threw ' + e?.message);
    const innerF = nestedF ? await nestedF : 'never called';
    check('5b re-entered and failing: one call to the sub, the same error to both callers', rf.stops === 1 && outerF === 'threw rf: will not stop' && innerF === outerF, `stops ${rf.stops}; ${outerF} / ${innerF}`);
    check('5b closure reads incomplete after that failure', c.closureIncomplete === true);
    canStop = true;
    let e = null; try { await c.stop(); } catch (x) { e = x; }
    check('5b the failed sub closes on retry', e === null && rf.stops === 2 && c.closureIncomplete === false, `e ${e?.message}, stops ${rf.stops}`);
  }

  // 6. A SUB THAT REJECTS WITH null IS STILL A FAILURE (Aster c9924a53). null
  // was also the "no error yet" sentinel, so the pass ended without throwing
  // and the peer reported closed true over an incomplete closure.
  {
    const { AxonaPeer } = await import('../src/dht/AxonaPeer.js');
    const c = new CompositeTransport({ localNodeId: BigInt('0x' + id.id), log: () => {} });
    const nul = sub('nul'); let canStop = false;
    nul.stop = () => { nul.stops++; if (!canStop) return Promise.reject(null); nul.started = false; return Promise.resolve(); };
    c.addSubtransport(nul); await c.start(BigInt('0x' + id.id));
    let e = 'none'; try { await c.stop(); } catch (x) { e = x; }
    check('6 composite.stop() throws an Error when a sub rejects with null', e instanceof Error, `threw ${e === 'none' ? 'nothing' : String(e)}`);
    check('6 closure is incomplete', c.closureIncomplete === true);
    const r1 = await AxonaPeer.prototype._stopTransport.call({ _transport: c, _node: null });
    check('6 the peer reports closed false with a readable error, not closed true', r1?.closed === false && typeof r1.closeError === 'string' && r1.closeError.length > 0, JSON.stringify(r1));
    canStop = true;
    const r2 = await AxonaPeer.prototype._stopTransport.call({ _transport: c, _node: null });
    check('6 closed true only after the sub stops on retry', r2?.closed === true && c.closureIncomplete === false, JSON.stringify(r2));
  }

  // 7. closeUrgent THEN start(): THE MANAGER COMES BACK AS IT WAS (Aster
  // c9924a53). closeUrgent stopped the manager before the restart record was
  // taken, so a ticking manager came back with no timer.
  {
    const { AxonaPeer } = await import('../src/dht/AxonaPeer.js');
    const { AxonaDomain, NeuronNode } = await import('../src/index.js');
    const { simTransport, SimNetwork } = await import('../src/transport/sim/index.js');
    const build = async () => {
      const network = new SimNetwork();
      const ident = await createNodeIdentity({ lat: 38, lng: -77 });
      const t = simTransport({ network, identity: ident, heartbeatMs: 0 });
      await t.start(ident.id);
      const node = new NeuronNode({ id: BigInt('0x' + ident.id), lat: 38, lng: -77 });
      node.transport = t;
      const peer = new AxonaPeer({ domain: new AxonaDomain({ k: 8 }), node, nodeIdentity: ident, transport: t });
      await peer.start();
      return { peer, am: peer._requireAxonaManager('fence-stop-twice') };
    };
    // a ticking manager (the default one arms its timer)
    for (const how of ['stop', 'closeUrgent']) {
      const { peer, am } = await build();
      const ticking = !!am._timer;
      if (how === 'stop') await peer.stop(); else await peer.closeUrgent();
      const stoppedNow = am._stopped === true && !am._timer;
      await peer.start();
      check(`7 timed manager, ${how} then start(): it was ticking, it stopped, and it ticks again`, ticking && stoppedNow && am._stopped === false && !!am._timer, `ticking ${ticking}, stopped ${stoppedNow}, after: _stopped ${am._stopped}, timer ${!!am._timer}`);
      await peer.closeUrgent();
    }
    // a manually driven manager (no timer, as the engine path uses)
    for (const how of ['stop', 'closeUrgent']) {
      const { peer, am } = await build();
      am.stop(); am._stopped = false;               // driven by hand: no timer, not stopped
      if (how === 'stop') await peer.stop(); else await peer.closeUrgent();
      await peer.start();
      check(`7 manual manager, ${how} then start(): serving again and still no timer`, am._stopped === false && !am._timer, `_stopped ${am._stopped}, timer ${!!am._timer}`);
      await peer.closeUrgent();
    }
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
