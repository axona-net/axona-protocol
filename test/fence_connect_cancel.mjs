#!/usr/bin/env node
// =====================================================================
// fence_connect_cancel.mjs — a cancelled connect() leaves nothing behind
// (Environment-Gated Disconnect, David 2026-12-22 "complete the current
// implementation"). The session fixture proved cancellation against a stand-in
// connector. This file proves it against connect() itself:
//
//   [W] the REAL web transport (webTransport from src/transport/web) on a
//       socket double: the abort lands while the bridge handshake is pending.
//   [R] the real AxonaPeer on the sim transport: the abort lands while
//       connect() waits for the mesh (peer.ready).
//   [S] createManagedSession driving connect() with the generation's signal.
//
// Not covered here: a live RTCPeerConnection. The socket double never offers
// one, and node-datachannel is not loaded. That is the testnet soak's work.
//
// Mutants (red): drop the teardown in connect()'s catch → W2, R1; drop the
// race on transport.start → W2 (connect never rejects); drop the pre-check →
// W1; leave the abort listener attached on success → R3.
// Run: node test/fence_connect_cancel.mjs
// =====================================================================
import { connect } from '../src/connect.js';
import { createManagedSession } from '../src/session.js';
import { createNodeIdentity } from '../src/identity/index.js';
import { SimNetwork, simTransport } from '../src/transport/sim/index.js';
import { AxonaPeer } from '../src/dht/AxonaPeer.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { const b = !!ok; console.log(`  ${b ? '✓' : '✗'} ${label}${b ? '' : ' ' + String(extra)}`); b ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const watchdog = setTimeout(() => { console.log('  ✗ WATCHDOG: did not finish within 90 s'); process.exit(1); }, 90_000);
const settle = (p) => p.then((v) => ({ ok: true, v }), (e) => ({ ok: false, e }));
const within = (p, ms) => Promise.race([settle(p), wait(ms).then(() => ({ ok: false, late: true }))]);

// A WebSocket that opens and then says nothing: the bridge never sends its welcome.
const sockets = [];
class SilentWS {
  constructor(url) { this.url = url; this.readyState = 0; this.sent = []; this.closed = 0; this._l = new Map(); sockets.push(this);
    queueMicrotask(() => { if (this.readyState === 0) { this.readyState = 1; this._fire('open', {}); } }); }
  addEventListener(t, h) { (this._l.get(t) || this._l.set(t, new Set()).get(t)).add(h); }
  removeEventListener(t, h) { this._l.get(t)?.delete(h); }
  set onopen(h) { this.addEventListener('open', h); } set onmessage(h) { this.addEventListener('message', h); }
  set onclose(h) { this.addEventListener('close', h); } set onerror(h) { this.addEventListener('error', h); }
  _fire(t, ev) { for (const h of [...(this._l.get(t) || [])]) { try { h(ev); } catch { /* */ } } }
  send(d) { this.sent.push(d); }
  close(code = 1000) { if (this.readyState === 3) return; this.closed++; this.readyState = 3; queueMicrotask(() => this._fire('close', { code })); }
}
SilentWS.CONNECTING = 0; SilentWS.OPEN = 1; SilentWS.CLOSING = 2; SilentWS.CLOSED = 3;
// connect() looks for a WebRTC implementation before it builds the web transport. None is used here.
globalThis.RTCPeerConnection ??= class { constructor() { throw new Error('fence_connect_cancel: no RTCPeerConnection is expected'); } };
const LOC = { lat: 38, lng: -77 };
const webOpts = { WebSocketImpl: SilentWS };

console.log('fence_connect_cancel: a cancelled connect() rejects at once and closes what it built');

console.log('\n[W] the real web transport, the bridge handshake still pending');
{
  const ac = new AbortController(); ac.abort();
  const n0 = sockets.length;
  const r = await within(connect({ bridge: 'wss://bridge.invalid', location: LOC, web: webOpts, signal: ac.signal }), 2000);
  const bare = await within(connect({ signal: ac.signal }), 2000);     // no bridge, no location: a TypeError if anything were looked at first
  check('W1 a signal already aborted wins before anything is read or built: AbortError even with no other option given (not the TypeError for a missing location)', bare.ok === false && bare.e?.name === 'AbortError', JSON.stringify({ name: bare.e?.name, msg: bare.e?.message }));
  check('W1 a signal already aborted: AbortError, and no socket was ever opened', r.ok === false && !r.late && r.e?.name === 'AbortError' && sockets.length === n0, JSON.stringify({ late: r.late, name: r.e?.name, opened: sockets.length - n0 }));
}
{
  const ac = new AbortController();
  const n0 = sockets.length;
  const p = connect({ bridge: 'wss://bridge.invalid', location: LOC, web: webOpts, signal: ac.signal, ready: { timeoutMs: 30_000 } });
  await wait(300);
  const pending = await Promise.race([settle(p).then(() => 'settled'), wait(50).then(() => 'pending')]);
  const mine = sockets.slice(n0);
  const openBefore = mine.filter((s) => s.readyState === 1).length;
  const t0 = Date.now(); ac.abort();
  const r = await within(p, 2000); const tookMs = Date.now() - t0;
  check('W2 precondition: connect() is still pending on the handshake, holding one open socket', pending === 'pending' && mine.length === 1 && openBefore === 1, JSON.stringify({ pending, sockets: mine.length, openBefore }));
  check('W2 abort: AbortError within 500 ms, and the socket is closed', r.ok === false && !r.late && r.e?.name === 'AbortError' && r.e?.code === 'ABORT_ERR' && tookMs < 500 && mine.every((s) => s.readyState === 3), JSON.stringify({ late: r.late, name: r.e?.name, tookMs, states: mine.map((s) => s.readyState) }));
  await wait(6000);                                                     // the transport's own reconnect would have dialled again by now
  const after = sockets.slice(n0);
  check('W2 six seconds later nothing of that attempt is alive: no socket was opened again (the reconnect chain is dead), none is open', after.length === 1 && after.every((s) => s.readyState === 3), JSON.stringify({ sockets: after.length, states: after.map((s) => s.readyState) }));
}

console.log('\n[R] a real peer on the sim transport, connect() waiting for the mesh');
const net = new SimNetwork();
const simNode = async () => { const identity = await createNodeIdentity({ ...LOC, extractable: false }); return { identity, transport: simTransport({ network: net, identity, heartbeatMs: 0 }) }; };
{
  const { identity, transport } = await simNode();
  const ac = new AbortController();
  let stops = 0; const realStop = transport.stop.bind(transport);
  transport.stop = async (...a) => { stops++; return realStop(...a); };
  const built = []; const realPeerStart = AxonaPeer.prototype.start;
  AxonaPeer.prototype.start = function (...a) { built.push(this); return realPeerStart.apply(this, a); };
  const p = connect({ nodeIdentity: identity, transport, author: false, signal: ac.signal, ready: { minPeers: 5, timeoutMs: 30_000 } });
  await wait(400);
  const pending = await Promise.race([settle(p).then(() => 'settled'), wait(50).then(() => 'pending')]);
  const t0 = Date.now(); ac.abort();
  const r = await within(p, 3000); const tookMs = Date.now() - t0;
  AxonaPeer.prototype.start = realPeerStart;
  const peer = built[0];
  check('R1 abort while waiting for five peers that will never come: AbortError within 1 s (not the 30 s ready timeout), and the transport it was given is stopped',
    pending === 'pending' && r.ok === false && !r.late && r.e?.name === 'AbortError' && tookMs < 1000 && stops >= 1, JSON.stringify({ pending, late: r.late, name: r.e?.name, tookMs, stops }));
  check('R1 the peer connect() had started is closed too: not started, its manager stopped and its tick timer gone (it was never handed to anyone who could close it)',
    built.length === 1 && peer._started === false && (peer._axonaManager ? (peer._axonaManager._stopped === true && !peer._axonaManager._timer) : true), JSON.stringify({ built: built.length, started: peer?._started, amStopped: peer?._axonaManager?._stopped, timer: !!peer?._axonaManager?._timer }));
}
{
  const { identity, transport } = await simNode();
  const r = await within(connect({ nodeIdentity: identity, transport, author: false, ready: false }), 5000);
  check('R2 no signal: connect() behaves as before and returns a started peer', r.ok === true && r.v.peer._started === true, JSON.stringify({ ok: r.ok, err: r.e?.message }));
  await r.v?.disconnect?.();
}
{
  const { identity, transport } = await simNode();
  const ac = new AbortController();
  const added = [], removed = [];
  const sig = ac.signal; const a0 = sig.addEventListener.bind(sig), r0 = sig.removeEventListener.bind(sig);
  sig.addEventListener = (t, h, o) => { added.push(h); return a0(t, h, o); };
  sig.removeEventListener = (t, h, o) => { removed.push(h); return r0(t, h, o); };
  const r = await within(connect({ nodeIdentity: identity, transport, author: false, ready: false, signal: sig }), 5000);
  ac.abort(); await wait(100);                                          // an abort AFTER success must not touch the adopted peer
  check('R3 a connect() that succeeds releases its abort listener, and a later abort leaves the returned peer running',
    r.ok === true && added.length === 1 && removed.length === 1 && removed[0] === added[0] && r.v.peer._started === true, JSON.stringify({ ok: r.ok, added: added.length, removed: removed.length, started: r.v?.peer?._started }));
  await r.v?.disconnect?.();
}

console.log('\n[S] the managed session hands its generation signal to connect()');
{
  const n0 = sockets.length;
  const errors = [];
  const session = createManagedSession({
    connect: async ({ signal }) => (await connect({ bridge: 'wss://bridge.invalid', location: LOC, web: webOpts, signal, ready: { timeoutMs: 30_000 } })).peer,
    onStartSubscriptions: async () => {}, onStopSubscriptions: () => {},
    onError: (e) => errors.push(String(e?.name || e)),
  });
  const starting = session.start('fence');
  await wait(300);
  const mine = () => sockets.slice(n0);
  const mid = { state: session.state, sockets: mine().length, open: mine().filter((s) => s.readyState === 1).length };
  const t0 = Date.now();
  await session.suspend('fence-suspend', { urgent: true });
  await within(Promise.resolve(starting), 2000);
  const tookMs = Date.now() - t0;
  await wait(200);
  check('S1 a session suspended mid-connect: the real connect() is cancelled, its socket closed, no peer adopted, in under a second (not connectTimeoutMs)',
    mid.state === 'connecting' && mid.open === 1 && tookMs < 1000 && session.peer === null && mine().every((s) => s.readyState === 3), JSON.stringify({ mid, tookMs, peer: !!session.peer, states: mine().map((s) => s.readyState), state: session.state }));
  await session.close();
  await wait(6000);
  check('S1 six seconds after the session closed no socket has been opened again', mine().length === mid.sockets && mine().every((s) => s.readyState === 3), JSON.stringify({ sockets: mine().length, was: mid.sockets }));
}

clearTimeout(watchdog);
console.log(`\nfence_connect_cancel: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
