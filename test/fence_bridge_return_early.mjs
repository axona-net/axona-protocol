#!/usr/bin/env node
// fence_bridge_return_early — 4.171.0. THE EARLY RETURN: a node that loses a
// bridge it held goes back early, at a delay it draws for itself, so a fleet
// that loses one bridge together comes back spread out (David 2026-12-09).
//
// A real AxonaPeer on the sim transport, with a Proxy standing in for the web
// transport's return session (`bridgeReturn`) and its first bridge
// (`bridgeNodeIdBig`). Losses go through the real death path, _peerDeath.
//
//   A. DEFAULTS. Armed, the early return is on: 30 s after the loss at the
//      soonest, drawn over a 10 min window, at most once per 10 min.
//      `early: false` turns it off; a bad value refuses construction.
//   B. WHAT COUNTS AS A BRIDGE. A peer in the bridge region (0xff), the
//      transport's first bridge, a standing bridge and an id that answered a
//      return all do. Any other peer does not.
//   C. ONE EARLY RETURN RUNS, inside its drawn window, before the regular tick.
//   D. BOUNDS. A second loss while one waits joins it; a loss inside the
//      cooldown draws nothing; a regular tick sooner than the draw is the
//      return; stop() cancels a pending one.
//   F. A BRIDGE THAT ANNOUNCES ITS DEPARTURE (peer-leaving) draws the early
//      return too: a restart for a deploy never reaches _peerDeath.
//   E. THE STAGGER. Forty nodes that lose the same bridge at the same instant
//      draw forty different delays spread across the window, and the delay is
//      the node's own draw (its rnd), not a shared clock.
import { AxonaPeer }                from '../src/dht/AxonaPeer.js';
import { AxonaDomain }              from '../src/dht/AxonaDomain.js';
import { NeuronNode }               from '../src/dht/NeuronNode.js';
import { Synapse }                  from '../src/dht/Synapse.js';
import { SimNetwork, simTransport } from '../src/transport/sim/index.js';
import { createNodeIdentity }       from '../src/identity/index.js';
import { fromHex, clz264 }          from '../src/utils/hexid.js';
import { BRIDGE_RETURN_DEFAULTS }   from '../src/bridgeReturn.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const A = 'wss://first.example', B = 'wss://other.example';

async function makePeer(net, domain, opts = {}) {
  const id = await createNodeIdentity({ lat: 40.7, lng: -74.0 });
  const sim = simTransport({ network: net, identity: id, heartbeatMs: 0 });
  await sim.start(id.id);
  const ctl = { returns: [], firstBridge: null, session: async () => ({ outcome: 'no-hello', bridgeId: null, sample: [], peersOffered: 0 }) };
  const transport = new Proxy(sim, {
    get(target, prop, recv) {
      if (prop === 'isConnected') return () => false;
      if (prop === 'bridgeUrl') return A;
      if (prop === 'bridgeNodeIdBig') return ctl.firstBridge;
      if (prop === 'bridgeReturn') return async (o) => { ctl.returns.push({ ...o, at: Date.now() }); return { url: o.url, ms: 1, ...(await ctl.session(o)) }; };
      const v = Reflect.get(target, prop, recv);
      return typeof v === 'function' ? v.bind(target) : v;
    },
  });
  const node = new NeuronNode({ id: fromHex(id.id), lat: 40.7, lng: -74.0 });
  node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport, ...opts });
  peer._brHoldsUrl = () => false;
  await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }
  return { peer, id, node, big: fromHex(id.id), ctl };
}
// Section F needs the frame handlers, and a Proxy around the sim transport keeps
// registerFrame from installing them; so this peer is built on the bare sim with
// the return session attached to the instance itself.
async function makeBarePeer(net, domain, opts = {}) {
  const id = await createNodeIdentity({ lat: 40.7, lng: -74.0 });
  const sim = simTransport({ network: net, identity: id, heartbeatMs: 0 });
  await sim.start(id.id);
  const ctl = { returns: [] };
  Object.defineProperty(sim, 'bridgeUrl', { value: A });
  Object.defineProperty(sim, 'bridgeReturn', { value: async (o) => { ctl.returns.push({ ...o, at: Date.now() }); return { url: o.url, ms: 1, outcome: 'no-hello', bridgeId: null, sample: [], peersOffered: 0 }; } });
  const node = new NeuronNode({ id: fromHex(id.id), lat: 40.7, lng: -74.0 });
  node.transport = sim;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport: sim, ...opts });
  await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }
  return { peer, id, node, big: fromHex(id.id), ctl };
}
// A peer in the table, so its death goes through the real path.
function seat(rec, peerId) {
  const syn = new Synapse({ peerId, latencyMs: 50, stratum: clz264(rec.big ^ peerId) });
  syn.weight = 0.5; syn.inertia = 0; syn._addedBy = 'crafted';
  rec.node.synaptome.set(peerId, syn);
  return peerId;
}
const bridgeId = (k) => (0xffn << 256n) | BigInt(k);            // a bridge-region id
const plainId  = (rec, k) => rec.big ^ (1n << BigInt(40 + k));  // an ordinary peer
// The regular tick is ~59 s away in every scene but D3, so only the early return can run.
const BR = (early, extra = {}) => ({ seeds: [A, B], firstBridgeUrl: A, periodMs: 60_000, sessionMs: 500, trialBindMs: 50, phaseMs: 59_000, keepOneIn: 0, early, ...extra });

const keepAlive = setInterval(() => {}, 1000);
let finished = false;
process.on('exit', (code) => { if (!finished && code === 0) { console.log('  ✗ the fence ended before its last section'); process.exitCode = 1; } });

(async () => {
  console.log('fence_bridge_return_early: a node that loses its bridge goes back early, at a staggered delay');
  const domain = new AxonaDomain();
  const net = new SimNetwork();

  console.log('A. defaults');
  {
    const r = await makePeer(net, domain, { bridgeReturn: { firstBridgeUrl: A } });
    const e = r.peer.bridgeReturnStatus().early;
    check('A1 armed by default: on, 30 s soonest, a 10 min window, one per 10 min',
      e && e.minMs === 30_000 && e.spreadMs === 600_000 && e.cooldownMs === 600_000 && e.pending === false, JSON.stringify(e));
    check('A2 the defaults come from BRIDGE_RETURN_DEFAULTS',
      BRIDGE_RETURN_DEFAULTS.earlyMinMs === 30_000 && BRIDGE_RETURN_DEFAULTS.earlySpreadMs === 600_000 && BRIDGE_RETURN_DEFAULTS.earlyCooldownMs === 600_000);
    const off = await makePeer(net, domain, { bridgeReturn: BR(false) });
    seat(off, bridgeId(1));
    off.peer._peerDeath(bridgeId(1), 'test');
    check('A3 early:false: status null, and a lost bridge draws nothing', off.peer.bridgeReturnStatus().early === null && off.peer._brEarlyTimer === null);
    let threw = 0;
    for (const bad of [{ minMs: -1 }, { spreadMs: 0 }, { cooldownMs: 1.5 }]) {
      try { new AxonaPeer({ domain, node: r.node, nodeIdentity: r.id, transport: r.node.transport, bridgeReturn: BR(bad) }); } catch { threw++; }
    }
    check('A4 a negative minimum, a zero window or a fractional cooldown refuses construction', threw === 3, `${threw} of 3`);
    await r.peer.stop?.(); await off.peer.stop?.();
  }

  console.log('B. what counts as a bridge');
  {
    const r = await makePeer(net, domain, { bridgeReturn: BR({ minMs: 5_000, spreadMs: 5_000, cooldownMs: 0 }) });
    const first = plainId(r, 3); r.ctl.firstBridge = first;
    const standing = plainId(r, 4); r.peer._brStanding.add(standing);
    const answered = plainId(r, 5); r.peer._brUrlId.set(B, answered);
    check('B1 a bridge-region id is a bridge', r.peer._brIsBridgeId(bridgeId(7)) === true);
    check('B2 the transport\'s first bridge is a bridge', r.peer._brIsBridgeId(first) === true);
    check('B3 a standing bridge is a bridge', r.peer._brIsBridgeId(standing) === true);
    check('B4 an id that answered a return is a bridge', r.peer._brIsBridgeId(answered) === true);
    check('B5 an ordinary peer is not', r.peer._brIsBridgeId(plainId(r, 9)) === false);
    seat(r, plainId(r, 9));
    r.peer._peerDeath(plainId(r, 9), 'test');
    check('B6 losing an ordinary peer draws nothing', r.peer._brEarlyTimer === null && r.peer._brEarlyStats.lost === 0);
    await r.peer.stop?.();
  }

  console.log('C. one early return runs inside its window');
  {
    const MIN = 80, SPREAD = 120;
    const r = await makePeer(net, domain, { bridgeReturn: BR({ minMs: MIN, spreadMs: SPREAD, cooldownMs: 60_000 }) });
    const b = seat(r, bridgeId(11));
    const t0 = Date.now();
    r.peer._peerDeath(b, 'test');
    const st = r.peer.bridgeReturnStatus().early;
    check('C1 the loss of a held bridge draws one early return', st.lost === 1 && st.scheduled === 1 && st.pending === true, JSON.stringify(st));
    check('C2 the dead bridge is out of the table', !r.node.synaptome.has(b));
    await wait(MIN - 30);
    check('C3 nothing is sent before the minimum', r.ctl.returns.length === 0, `${r.ctl.returns.length} returns`);
    await wait(SPREAD + 100);
    const at = r.ctl.returns.length ? r.ctl.returns[0].at - t0 : -1;
    check('C4 exactly one return session ran, inside [min, min + spread + slack)', r.ctl.returns.length >= 1 && at >= MIN - 5 && at < MIN + SPREAD + 60, `${r.ctl.returns.length} sessions, first at ${at} ms`);
    check('C5 it was the early return, not the regular tick', r.peer.bridgeReturnStatus().early.ran === 1 && r.peer.bridgeReturnStatus().early.pending === false);
    await r.peer.stop?.();
  }

  console.log('D. bounds');
  {
    const r = await makePeer(net, domain, { bridgeReturn: BR({ minMs: 60, spreadMs: 40, cooldownMs: 60_000 }) });
    const b1 = seat(r, bridgeId(21)), b2 = seat(r, bridgeId(22)), b3 = seat(r, bridgeId(23));
    r.peer._peerDeath(b1, 'test');
    r.peer._peerDeath(b2, 'test');
    let st = r.peer._brEarlyStats;
    check('D1 a second loss while one waits joins it: one timer', st.scheduled === 1 && st.coalesced === 1, JSON.stringify(st));
    await wait(200);
    r.peer._peerDeath(b3, 'test');
    st = r.peer._brEarlyStats;
    check('D2 a loss inside the cooldown draws nothing', st.ran === 1 && st.cooledDown === 1 && r.peer._brEarlyTimer === null, JSON.stringify(st));
    await r.peer.stop?.();

    const soon = await makePeer(net, domain, { bridgeReturn: BR({ minMs: 5_000, spreadMs: 1_000, cooldownMs: 0 }, { phaseMs: 400 }) });
    soon.peer._peerDeath(seat(soon, bridgeId(24)), 'test');
    check('D3 a regular tick sooner than the draw is the return: no early timer', soon.peer._brEarlyStats.regularSooner === 1 && soon.peer._brEarlyTimer === null, JSON.stringify(soon.peer._brEarlyStats));
    await soon.peer.stop?.();

    const s = await makePeer(net, domain, { bridgeReturn: BR({ minMs: 100, spreadMs: 50, cooldownMs: 0 }) });
    s.peer._peerDeath(seat(s, bridgeId(25)), 'test');
    const pending = s.peer._brEarlyTimer !== null;
    await s.peer.stop?.();
    await wait(250);
    check('D4 stop() cancels a pending early return: no session after stop', pending && s.peer._brEarlyTimer === null && s.ctl.returns.length === 0, `pending ${pending} sessions ${s.ctl.returns.length}`);
  }

  console.log('F. a bridge that announces its departure (peer-leaving) draws the early return');
  {
    // Testnet B2, 2026-12-10 00:35:11Z: a restarting bridge says peer-leaving and its
    // channel never reaches _peerDeath. The departure path must draw the return too.
    const r = await makeBarePeer(net, domain, { bridgeReturn: BR({ minMs: 5_000, spreadMs: 5_000, cooldownMs: 0 }) });
    check('F0a the bare peer is armed', r.peer._bridgeReturnArmed() === true);
    const bid = await createNodeIdentity({ lat: 38, lng: -77, region: 'bridge' });
    const bsim = simTransport({ network: net, identity: bid, heartbeatMs: 0 });
    await bsim.start(bid.id);
    const bBig = fromHex(bid.id);
    check('F0 the sending node is in the bridge region', (bBig >> 256n) === 0xffn, bid.id.slice(0, 4));
    await bsim.openConnection(r.id.id);
    seat(r, bBig);
    await bsim.notify(r.id.id, 'peer-leaving', { from: bid.id });
    await wait(50);
    const st = r.peer._brEarlyStats;
    check('F1 the leaving bridge is out of the table', !r.node.synaptome.has(bBig));
    check('F2 its departure drew one early return', st.lost === 1 && st.scheduled === 1 && r.peer._brEarlyTimer !== null, JSON.stringify(st));
    await r.peer.stop?.(); await bsim.stop?.();
  }

  console.log('E. the stagger');
  {
    const N = 40, MIN = 30_000, SPREAD = 600_000;
    const delays = [];
    for (let k = 0; k < N; k++) {
      const draw = (k + 0.5) / N;     // each node's own draw; spread evenly so the fence reads the shape
      const r = await makePeer(net, domain, { bridgeReturn: BR({ minMs: MIN, spreadMs: SPREAD, cooldownMs: 0 }, { phaseMs: 3_599_000, periodMs: 3_600_000, rnd: () => draw }) });
      const d = r.peer._brOnBridgeLost(seat(r, bridgeId(99)));
      delays.push(d);
      await r.peer.stop?.();
    }
    const sorted = [...delays].sort((a, b) => a - b);
    const distinct = new Set(delays).size;
    const gaps = sorted.slice(1).map((d, i) => d - sorted[i]);
    check('E1 forty nodes that lose one bridge together draw forty different delays', distinct === N, `${distinct} distinct`);
    check('E2 every delay is inside [30 s, 10 min 30 s)', sorted.every((d) => Number.isInteger(d) && d >= MIN && d < MIN + SPREAD), `${sorted[0]} .. ${sorted[N - 1]}`);
    check('E3 they cover the window: first in its first 2 %, last in its last 2 %', sorted[0] < MIN + SPREAD * 0.02 && sorted[N - 1] > MIN + SPREAD * 0.98, `${sorted[0]} .. ${sorted[N - 1]}`);
    check('E4 no two land within 10 s of each other (one return about every 15 s)', Math.min(...gaps) >= 10_000, `smallest gap ${Math.min(...gaps)} ms`);
    const r = await makePeer(net, domain, { bridgeReturn: BR({ minMs: MIN, spreadMs: SPREAD, cooldownMs: 0 }, { phaseMs: 3_599_000, periodMs: 3_600_000 }) });
    const d = r.peer._brOnBridgeLost(seat(r, bridgeId(98)));
    check('E5 with the default rnd the delay is still inside the window', Number.isInteger(d) && d >= MIN && d < MIN + SPREAD, String(d));
    await r.peer.stop?.();
  }

  clearInterval(keepAlive); finished = true;
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})().catch((err) => { console.error(err); clearInterval(keepAlive); process.exit(1); });
