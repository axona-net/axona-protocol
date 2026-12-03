#!/usr/bin/env node
// repro_bridge_island — REPRODUCTION, expected to FAIL on kernel 4.160.0.
// The #council root split of 2026-12-02/03 (ops/STATE.md 17:17Z–18:50Z):
// a restarted bridge became an island because
//   D2  CompositeTransport has no setSignalRelay, so AxonaPeer.start() never
//       registers the mesh signal relay on a bridge; with the upstream socket
//       retired every outbound offer is dropped at the source;
//   D3  a candidate that exhausted its attempts is never dialed again and is
//       never evicted, so a full cache (kCache) refuses every new nominee and
//       the fill stops for the life of the process.
// Each check states what a HEALTHY kernel does. On 4.160.0: A1, A2, C2, C3 fail.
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

(async () => {
  console.log('repro_bridge_island: a bridge that cannot signal its dials, and a fill that never recovers');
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
    await f.peer.stop().catch(() => {}); await q.peer.stop().catch(() => {});
  }

  console.log(`\nrepro_bridge_island: ${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})().catch((e) => { console.error(e); process.exit(1); });
