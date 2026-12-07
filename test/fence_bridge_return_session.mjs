#!/usr/bin/env node
// fence_bridge_return_session — 4.163.0. THE RETURN SESSION of the web
// transport (axona-docs Bridge-Return v0.4, 5.2): a node that is already
// meshed opens a second socket to another bridge, takes its sample, dials
// the bridge's own handle, and lets the socket go.
//
// The fence scripts two fake bridges over a fake WebSocket, keyed by URL:
// FIRST is the bridge the node entered through, OTHER is the return bridge.
//
//   A. ITS OWN SOCKET. The client-hello goes out on a second socket to the
//      OTHER address. The first bridge's socket sends nothing and its state
//      does not move: still graduated, no reconnect, no new socket to FIRST.
//   B. THE SAMPLE IS NOT DIALLED. The other bridge's list names its own
//      handle, two door clients and a sample of node ids: ONE offer is sent,
//      to the bridge's handle, on the return socket, with an attempt id. No
//      door client is dialled and the kernel's peer-list handlers hear
//      nothing. The sample comes back in the result.
//   C. NO COLLISION. `c7` from the first bridge and `c7` from the other are
//      two connections: the mesh's `c7` entry is untouched by the return.
//   D. BOUND. When the channel binds the session reports `bound` with the
//      bridge's id and closes its own socket.
//   E. ALREADY HELD. The bridge's hello is verified and not answered; when
//      this node already holds that bridge, nothing is dialled.
//   F. THE BOUND. No welcome: `no-hello` at the deadline. A welcome and no
//      bind: `hello`, and the half-open dial is gone from the mesh.
//   G. AFTER THE SESSION a signal for its key is NOT SENT: it never falls
//      through to the first bridge's socket.
//   H. NO OVERLAP, and stop() ends a session.
//   I. A signal on the return socket from any other handle is ignored.
import { webTransport }       from '../src/transport/web/index.js';
import { createNodeIdentity } from '../src/identity/index.js';
import { buildAuthHello, cbvFromNonces } from '../src/transport/handshake-auth.js';
import { fromHex }            from '../src/utils/hexid.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const FIRST = 'wss://first.example', OTHER = 'wss://other.example';
const sockets = [];
let script = null;   // (sock, frame) => void, for every frame the client sends
class FakeWebSocket {
  constructor(url) {
    this.url = url; this.sent = []; this._l = new Map(); this.readyState = 0; this.closedWith = null; this.n = sockets.push(this);
    queueMicrotask(() => { this.readyState = 1; this._fire('open'); });
  }
  addEventListener(t, h) { if (!this._l.has(t)) this._l.set(t, new Set()); this._l.get(t).add(h); }
  send(data) { if (this.readyState !== 1) throw new Error('socket not open'); const f = JSON.parse(data); this.sent.push(f); queueMicrotask(() => { try { script?.(this, f); } catch (e) { console.error('script threw', e); } }); }
  serverSend(frame) { if (this.readyState === 1) this._fire('message', { data: JSON.stringify(frame) }); }
  serverClose(code, reason = '') { this.readyState = 3; this._fire('close', { code, reason }); }
  close(code = 1000, reason = '') { if (this.readyState === 3) return; this.closedWith = { code, reason }; this.readyState = 3; queueMicrotask(() => this._fire('close', { code, reason })); }
  _fire(t, ev = {}) { const s = this._l.get(t); if (s) for (const h of s) { try { h(ev); } catch {} } }
}
class FakeDC { constructor() { this.readyState = 'connecting'; } close() { this.readyState = 'closed'; } send() {} }
class FakePC {
  constructor() { this.connectionState = 'new'; this.iceConnectionState = 'new'; this.signalingState = 'stable'; this.localDescription = null; this.remoteDescription = null; }
  createDataChannel() { return new FakeDC(); }
  async createOffer() { return { type: 'offer', sdp: 'v=0' }; }
  async createAnswer() { return { type: 'answer', sdp: 'v=0' }; }
  async setLocalDescription(d) { this.localDescription = d; }
  async setRemoteDescription(d) { this.remoteDescription = d; }
  async addIceCandidate() {}
  async getStats() { return new Map(); }
  close() { this.connectionState = 'closed'; }
}
globalThis.RTCPeerConnection = FakePC;

const hex66 = (b) => b.toString(16).padStart(2, '0') + 'ab'.repeat(32);
const SAMPLE = [hex66(0x88), hex66(0x89)];
const to = (url) => sockets.filter((s) => s.url === url);
const offers = (sock) => sock.sent.filter((f) => f.type === 'signal' && f.payload?.kind === 'sdp-offer');

(async () => {
  console.log('fence_bridge_return_session: a meshed node goes back to another bridge');
  const id = await createNodeIdentity({ lat: 40.71, lng: -74.0 });
  const otherBridge = await createNodeIdentity({ lat: 37.77, lng: -122.42 });
  const events = [];
  const log = (e, c) => events.push({ e, c });
  const has = (e) => events.some((x) => x.e === e);
  const states = [];
  const kernelLists = [];

  const t = webTransport({ bridgeUrl: FIRST, identity: id, WebSocketImpl: FakeWebSocket, log, graduationMeshFloor: 0, handshakeTimeoutMs: 60000, reconnect: true });
  t.onBridgeState?.((s) => states.push(s));
  t.onPeerList((l) => kernelLists.push(l));

  // The other bridge's behaviour is switched per scenario.
  let other = { welcome: true, list: true, hello: false, answer: false };
  script = (sock, frame) => {
    if (sock.url === FIRST) {
      if (frame.type !== 'client-hello') return;
      sock.serverSend({ type: 'welcome', connId: 'c1', serverT: Date.now(), version: 'fake', kernelVersion: 'fake', serverNonce: 'n1' });
      sock.serverSend({ type: 'peer-list', peers: ['c7'], serverT: Date.now() });
      setTimeout(() => sock.serverClose(4200, 'meshed — released by bridge'), 30);
      return;
    }
    if (frame.type === 'client-hello') {
      if (!other.welcome) return;
      sock.serverSend({ type: 'welcome', connId: 'c9', serverT: Date.now(), version: 'fake', kernelVersion: 'fake', serverNonce: 'n9', turn: { urls: ['turn:other.example:3478'], username: 'u', credential: 'x', ttlSeconds: 60 } });
      if (other.list) sock.serverSend({ type: 'peer-list', peers: ['c-self-ab12cd34', 'c7', 'c8'], graduated: SAMPLE, serverT: Date.now() });
      if (other.hello) buildAuthHello({ identity: otherBridge, cbv: cbvFromNonces('n9', 'c9', 'bridge') }).then((body) => sock.serverSend({ type: 'axona', payload: { k: 'ntf', type: 'hello', body } }));
      return;
    }
    if (frame.type === 'signal' && frame.payload?.kind === 'sdp-offer' && other.answer) {
      sock.serverSend({ type: 'signal', from: 'c8', payload: { kind: 'sdp-answer', sdp: { type: 'answer', sdp: 'v=0' }, attempt: frame.payload.attempt } });
      sock.serverSend({ type: 'signal', from: frame.to, payload: { kind: 'sdp-answer', sdp: { type: 'answer', sdp: 'v=0' }, attempt: frame.payload.attempt } });
    }
  };

  t.start().catch(() => {});
  await sleep(150);
  const first = to(FIRST)[0];
  check('setup: entered through the first bridge, dialled its c7, graduated', to(FIRST).length === 1 && offers(first).length === 1 && offers(first)[0].to === 'c7' && has('bridge-graduated'), events.map((x) => x.e).join(','));
  const firstSentBefore = first.sent.length, statesBefore = states.length, listsBefore = kernelLists.length;
  const c7Before = t.mesh._peers.get('c7');

  // ── A–D ──
  other = { welcome: true, list: true, hello: false, answer: true };
  const seenSignals = [];
  const origOnSignal = t.mesh.onSignal.bind(t.mesh);
  t.mesh.onSignal = (from, payload) => { seenSignals.push({ from, kind: payload?.kind }); return origOnSignal(from, payload); };
  const p = t.bridgeReturn({ url: OTHER, timeoutMs: 3000, helloWaitMs: 50 });
  const p2 = t.bridgeReturn({ url: OTHER, timeoutMs: 3000 });
  await sleep(300);
  const ret = to(OTHER)[0];
  const ch = ret?.sent.find((f) => f.type === 'client-hello');
  check('A1 a second socket carries the client-hello to the other bridge', to(OTHER).length === 1 && ch && ch.nodeId === id.id && ch.intent === undefined, JSON.stringify(ch));
  check('A2 the first bridge\'s socket sent nothing and none was reopened', first.sent.length === firstSentBefore && to(FIRST).length === 1);
  check('A3 the first bridge\'s state did not move', states.length === statesBefore && t.bridgeState === 'graduated', `${states.slice(statesBefore).join(',')} ${t.bridgeState}`);
  const ro = ret ? offers(ret) : [];
  check('B1 ONE offer, to the bridge\'s own handle, on the return socket, with an attempt id', ro.length === 1 && ro[0].to === 'c-self-ab12cd34' && typeof ro[0].payload.attempt === 'string', JSON.stringify(ro.map((f) => f.to)));
  check('B2 no door client of the other bridge was dialled', !ret.sent.some((f) => f.type === 'signal' && (f.to === 'c7' || f.to === 'c8')) && !t.mesh._peers.has('c8') && !events.some((x) => ['c8', 'c-self-ab12cd34'].includes(x.c?.peerId) || ['c8', 'c-self-ab12cd34'].includes(x.c?.to)), JSON.stringify(events.filter((x) => ['c8', 'c-self-ab12cd34'].includes(x.c?.peerId) || ['c8', 'c-self-ab12cd34'].includes(x.c?.to)).map((x) => x.e)));
  check('B3 the kernel\'s peer-list handlers heard nothing', kernelLists.length === listsBefore);
  check('B4 the other bridge\'s TURN credential was not installed', !has('turn-config-failed') && events.filter((x) => x.e === 'bridge-welcome').length === 1);
  check('C1 the mesh\'s c7 entry is the first bridge\'s, untouched', t.mesh._peers.get('c7') === c7Before && c7Before != null);
  const key = [...t.mesh._peers.keys()].find((k) => k.startsWith('ret'));
  check('C2 the return dial lives under a minted key', key === 'ret1~c-self-ab12cd34', String(key));
  check('I1 the answer from the bridge\'s handle reached the mesh under that key; the one from c8 did not', seenSignals.filter((x) => x.from === key && x.kind === 'sdp-answer').length === 1 && seenSignals.length === 1, JSON.stringify(seenSignals));
  check('H1 a second session while one runs is refused as overlap', (await p2).outcome === 'overlap' && to(OTHER).length === 1);
  // The channel binds (the transport's own bind call, as mesh auth makes it).
  const bridgeBig = fromHex(otherBridge.id);
  t.webrtc.bindPeer(bridgeBig, key, 'k1');
  const r = await p;
  check('D1 the session reports bound, with the bridge\'s id and the sample', r.outcome === 'bound' && r.bridgeId === bridgeBig && JSON.stringify(r.sample) === JSON.stringify(SAMPLE) && r.peersOffered === 3, JSON.stringify({ o: r.outcome, s: r.sample.length }));
  check('D2 it closed its own socket', ret.closedWith?.code === 1000, JSON.stringify(ret.closedWith));
  check('D3 the bound channel was not torn down with the session', t.mesh._peers.has(key));
  check('A4 still graduated, still one socket to the first bridge', t.bridgeState === 'graduated' && to(FIRST).length === 1 && states.length === statesBefore);

  // ── G: after the session, a signal for its key is not sent anywhere ──
  const sentFirst = first.sent.length, sentRet = ret.sent.length;
  const g = t.mesh._sendSignal(key, { kind: 'ice', candidate: {} });
  check('G1 a signal for a finished session\'s key is not sent, and not on the first socket', g === false && first.sent.length === sentFirst && ret.sent.length === sentRet, String(g));

  // ── E: the bridge is already held ──
  other = { welcome: true, list: true, hello: true, answer: false };
  const r2 = await t.bridgeReturn({ url: OTHER, timeoutMs: 3000, helloWaitMs: 1000 });
  const ret2 = to(OTHER)[1];
  check('E1 a bridge this node already holds is recognised by its verified hello', r2.outcome === 'already-held' && r2.bridgeId === bridgeBig, r2.outcome);
  check('E2 nothing was dialled and the hello was not answered', offers(ret2).length === 0 && !ret2.sent.some((f) => f.type === 'axona') && ![...t.mesh._peers.keys()].some((k) => k.startsWith('ret2')));

  // ── F: the bound ──
  other = { welcome: false, list: false, hello: false, answer: false };
  const t0 = Date.now();
  const r3 = await t.bridgeReturn({ url: OTHER, timeoutMs: 300 });
  check('F1 no welcome: no-hello at the deadline', r3.outcome === 'no-hello' && Date.now() - t0 >= 280 && Date.now() - t0 < 1500, `${r3.outcome} ${Date.now() - t0}`);
  check('F2 the socket was closed by the session', to(OTHER)[2].closedWith?.code === 1000);
  other = { welcome: true, list: true, hello: false, answer: false };
  t.webrtc.unbindPeer(key);                       // the bridge is no longer held
  const r4 = await t.bridgeReturn({ url: OTHER, timeoutMs: 400, helloWaitMs: 20 });
  check('F3 a welcome and a dial that never binds: hello', r4.outcome === 'hello' && offers(to(OTHER)[3]).length === 1, r4.outcome);
  check('F4 the half-open dial is gone from the mesh', ![...t.mesh._peers.keys()].some((k) => k.startsWith('ret4')), [...t.mesh._peers.keys()].join(','));
  other = { welcome: true, list: false, hello: false, answer: false };
  const r5 = await t.bridgeReturn({ url: OTHER, timeoutMs: 300 });
  check('F5 a welcome and no list: hello', r5.outcome === 'hello');
  check('F6 an address that is not a socket address is refused', (await t.bridgeReturn({ url: 'http://x' })).outcome === 'bad-address' && (await t.bridgeReturn({})).outcome === 'bad-address');

  // ── H: stop ends a session ──
  other = { welcome: false, list: false, hello: false, answer: false };
  const p6 = t.bridgeReturn({ url: OTHER, timeoutMs: 5000 });
  await sleep(30);
  await t.stop().catch(() => {});
  const r6 = await p6;
  check('H2 stop() ends a running session', r6.outcome === 'stopped', r6.outcome);
  check('H3 after stop no session starts', (await t.bridgeReturn({ url: OTHER })).outcome === 'stopped');
  const st = t.bridgeReturnStats();
  check('H4 the counters agree', st.bound === 1 && st.alreadyHeld === 1 && st.noHello === 1 && st.hello === 2 && st.overlap === 1 && st.running === null, JSON.stringify(st));

  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})();
