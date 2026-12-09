#!/usr/bin/env node
// fence_bridge_return_peer — 4.163.0. THE PEER SIDE of the periodic bridge
// return (axona-docs Bridge-Return v0.4, item 5): a real AxonaPeer on the sim
// transport, with a Proxy standing in for the web transport's return session
// (`bridgeReturn`), relay dial (`connectViaRelay`) and `closeConnection`.
//
//   A. OFF BY DEFAULT. Without the option nothing is armed, no timer runs and
//      the fill's ceiling is the cap.
//   B. THE FILL STOPS TWO SHORT (5.6). Armed, the ceiling is M − 2 and the
//      fill reads no availability at M − 2. The admission gate still rules
//      against M itself.
//   C. THE TIMER (5.3). Ticks land one period apart on a stable phase.
//   D. WHICH BRIDGE (5.5). The pick is never the first bridge; when the pick
//      does not answer the first bridge is tried ONCE, inside the same
//      bound, and the pick cools down.
//   E. THE TRIAL (5.6). With the table at the cap, the ONE exploratory name
//      is still dialled (a reserved slot); any other name is deferred. When
//      it binds it is HELD: not a member, no incumbent touched. Without a
//      verdict it is released, and the channel the return opened to the
//      bridge is given back.
//   F. A verdict of promote admits it through the gate; a bridge this node
//      already held is not closed.
//   G. No bind inside the trial's bound: counted apart, nothing kept.
//   H. An empty sample, a sample of held peers, or no channel to the bridge:
//      `hello`, and nothing is dialled.
//   I. THE OFFER GOES THROUGH THE NAMER. While the trial runs, a signal to
//      the candidate is routed with the bridge as its first hop.
//   J. The bridge of a running return is on service duty; afterwards not.
//   K. Returns never overlap. L. stop() ends the timer.
import { AxonaPeer }                from '../src/dht/AxonaPeer.js';
import { AxonaDomain }              from '../src/dht/AxonaDomain.js';
import { NeuronNode }               from '../src/dht/NeuronNode.js';
import { Synapse }                  from '../src/dht/Synapse.js';
import { SimNetwork, simTransport } from '../src/transport/sim/index.js';
import { createNodeIdentity }       from '../src/identity/index.js';
import { fromHex, toHex, clz264 }   from '../src/utils/hexid.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const ARMED = { synaptomeMaintain: { kNear: 5, maxPerTick: 3, kCache: 8, pPending: 2, directoryMs: 1000 }, attemptGuard: {}, admissionGate: { kNear: 5, sparseFloor: 2, closeGraceMs: 60000 } };
const A = 'wss://first.example', B = 'wss://other.example';

async function makePeer(net, domain, opts = {}) {
  const id = await createNodeIdentity({ lat: 40.7, lng: -74.0 });
  const sim = simTransport({ network: net, identity: id, heartbeatMs: 0 });
  await sim.start(id.id);
  const ctl = { boundCb: null, relay: [], relayReturn: 'inc-1', opens: [], closed: [], connected: true, returns: [], session: () => ({ outcome: 'no-hello', bridgeId: null, sample: [], peersOffered: 0 }), hasReturn: true };
  const transport = new Proxy(sim, {
    get(target, prop, recv) {
      if (prop === 'onPeerBound') return (h) => { ctl.boundCb = h; return target.onPeerBound(h); };
      if (prop === 'isConnected') return (x) => (typeof ctl.connected === 'function' ? ctl.connected(x) : ctl.connected);
      if (prop === 'connectViaRelay') return (hex) => { ctl.relay.push(hex); return ctl.relayReturn; };
      if (prop === 'openConnection') return async (x) => { ctl.opens.push(x); return false; };
      if (prop === 'closeConnection') return async (x) => { ctl.closed.push(x); };
      if (prop === 'bridgeUrl') return ctl.bridgeUrl ?? undefined;
      if (prop === 'bridgeReturn') return !ctl.hasReturn ? undefined : async (o) => { ctl.returns.push({ ...o, at: Date.now() }); return { url: o.url, ms: 1, ...(await ctl.session(o)) }; };
      const v = Reflect.get(target, prop, recv);
      return typeof v === 'function' ? v.bind(target) : v;
    },
  });
  const node = new NeuronNode({ id: fromHex(id.id), lat: 40.7, lng: -74.0 });
  node.transport = transport;
  const { realHeld = false, ...peerOpts } = opts;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport, ...peerOpts });
  // 4.167.0: the scenes before section T fence a node that HOLDS every bridge it knows (the pick's
  // old rule). Section T builds its peer with realHeld and reads the table.
  if (!realHeld) peer._brHoldsUrl = () => true;
  if (opts.admissionGate) peer._requireAxonaManager('fence');
  await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }
  return { peer, id, node, big: fromHex(id.id), hex: id.id, ctl };
}
function craft(rec, xorSeed) {
  const id = rec.big ^ xorSeed;
  const syn = new Synapse({ peerId: id, latencyMs: 50, stratum: clz264(rec.big ^ id) });
  syn.weight = 0.5; syn.inertia = 0; syn._addedBy = 'crafted';
  rec.node.synaptome.set(id, syn);
  return id;
}
const fillTo = (rec, n) => { let i = 1n; while (rec.node.synaptome.size < n) craft(rec, (i++ << 40n) | (i << 200n)); };
const members = (rec) => [...rec.node.synaptome.keys()].map(String).sort().join(',');
const BR = (extra = {}) => ({ seeds: [A, B], firstBridgeUrl: A, periodMs: 60_000, sessionMs: 2000, trialBindMs: 150, phaseMs: 59_000, keepOneIn: 0, ...extra });   // keepOneIn 0: these scenes fence the return that gives the bridge back; section N fences the keeper
const hexOf = (rec, seed) => toHex(rec.big ^ (1n << BigInt(seed)));

// The trial's own timers are unref'd, as a kernel timer must be. Without this the
// process would end, exit code 0, in the middle of section G.
const keepAlive = setInterval(() => {}, 1000);
let finished = false;
process.on('exit', (code) => { if (!finished && code === 0) { console.log('  ✗ the fence ended before its last section'); process.exitCode = 1; } });

(async () => {
  console.log('fence_bridge_return_peer: a meshed peer goes back to a bridge on a schedule');
  const domain = new AxonaDomain();
  const net = new SimNetwork();
  const M = domain.MAX_SYNAPTOME;

  console.log('A. off by default');
  {
    const r = await makePeer(net, domain, { ...ARMED });
    check('A1 without the option nothing is armed and no timer runs', r.peer.bridgeReturnStatus() === null && r.peer._brTimer === null && r.peer._bridgeReturnArmed() === false);
    check('A2 the fill\'s ceiling is the cap', r.peer._fillCap() === M && r.peer._capM() === M);
    check('A3 a tick does nothing', (await r.peer._bridgeReturnTick()) === null && r.ctl.returns.length === 0);
    const r2 = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR() });
    r2.ctl.hasReturn = false;
    check('A4 the option on a transport with no return session is not armed, and the ceiling is the cap', r2.peer._bridgeReturnArmed() === false && r2.peer._fillCap() === M);
    let threw = false; try { new AxonaPeer({ domain, node: r.node, nodeIdentity: r.id, transport: r.node.transport, bridgeReturn: { seeds: ['http://x'] } }); } catch { threw = true; }
    check('A5 a seed that is not an address refuses construction', threw);
    await r.peer.stop?.(); await r2.peer.stop?.();
  }

  console.log('B. the fill stops two short');
  {
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR() });
    check('B1 armed, the ceiling is M − 2', r.peer._bridgeReturnArmed() && r.peer._fillCap() === M - 2 && r.peer._capM() === M, `${r.peer._fillCap()} of ${M}`);
    fillTo(r, M - 3);
    check('B2 one below the ceiling the fill has room for one', r.peer._fillAvailability() === 1, String(r.peer._fillAvailability()));
    fillTo(r, M - 2);
    check('B3 at the ceiling the fill has no room', r.peer._fillAvailability() === 0);
    const stranger = r.big ^ (1n << 77n);
    r.ctl.relay.length = 0;
    const out = await r.peer._considerCandidate(stranger, 'gossip');
    check('B4 a name that is not the return\'s is deferred there, and nothing is dialled', out === 'deferred-deficit' && r.ctl.relay.length === 0, out);
    check('B5 the gate still rules against M itself', r.peer.gatePreflight(stranger).admit === true, JSON.stringify(r.peer.gatePreflight(stranger), (k, v) => (typeof v === 'bigint' ? 'big' : v)).slice(0, 200));
    check('B6 the status reports the ceiling and the plan', r.peer.bridgeReturnStatus().fillCap === M - 2 && r.peer.bridgeReturnStatus().plan.seeds === 2);
    await r.peer.stop?.();
  }

  console.log('C. the timer');
  {
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR({ periodMs: 200, phaseMs: 60, sessionMs: 100 }) });
    r.ctl.session = async () => ({ outcome: 'hello', bridgeId: null, sample: [], peersOffered: 0 });
    const t0 = Date.now();
    await wait(760);
    const at = r.ctl.returns.filter((x) => x.url === B || x.url === A).map((x) => x.at - t0);
    const firsts = r.peer._brStats.sessions;
    check('C1 one return per period: 3 or 4 sessions in 760 ms at a 200 ms period', firsts >= 3 && firsts <= 4, `${firsts} sessions; ${at.join(',')}`);
    const gaps = []; const starts = r.ctl.returns.filter((x, i, a) => i === 0 || x.at - a[i - 1].at > 100).map((x) => x.at);
    for (let i = 1; i < starts.length; i++) gaps.push(starts[i] - starts[i - 1]);
    check('C2 consecutive returns are one period apart (within 60 ms)', gaps.length >= 2 && gaps.every((g) => Math.abs(g - 200) < 60), `gaps ${gaps.join(',')} starts ${starts.length} returns ${r.ctl.returns.length}`);
    check('C3 the phase is the one given and it is kept', r.peer._brPhase === 60 && r.peer.bridgeReturnStatus().phaseMs === 60);
    const armedBefore = r.peer._brTimer !== null;
    await r.peer.stop?.();
    const clearedAtStop = r.peer._brTimer === null;
    const n = r.ctl.returns.length;
    await wait(450);
    check('L1 stop() clears the pending timer at once, and no return follows', armedBefore && clearedAtStop && r.ctl.returns.length === n && r.peer._brTimer === null, `${n} → ${r.ctl.returns.length}`);
  }

  console.log('D. which bridge');
  {
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR() });
    r.ctl.session = async (o) => (o.url === B ? { outcome: 'no-hello', bridgeId: null, sample: [], peersOffered: 0 } : { outcome: 'hello', bridgeId: null, sample: [], peersOffered: 0 });
    const out = await r.peer._bridgeReturnTick();
    check('D1 the pick is the other seed; the first bridge is tried once when it does not answer', r.ctl.returns.length === 2 && r.ctl.returns[0].url === B && r.ctl.returns[1].url === A, r.ctl.returns.map((x) => x.url).join(','));
    check('D2 the pick does not spend the whole bound when a fallback waits', r.ctl.returns[0].timeoutMs <= 1200 && r.ctl.returns[1].timeoutMs <= 2000, `${r.ctl.returns[0].timeoutMs} ${r.ctl.returns[1].timeoutMs}`);
    const st = r.peer.bridgeReturnStatus();
    check('D3 the pick that failed cools down; the first bridge does not', st.plan.cooling.length === 1 && st.plan.cooling[0].url === B && out === 'hello', JSON.stringify(st.plan.cooling));
    check('D4 attempts, timeouts and the fallback are counted per address', st.stats.byUrl[B].timeouts === 1 && st.stats.byUrl[A].fallbackTo === 1 && st.stats.byUrl[A].hellos === 1 && st.stats.outcomes.hello === 1);
    r.ctl.returns.length = 0;
    await r.peer._bridgeReturnTick();
    check('D5 next period, with the other seed cooling, the first bridge is the only choice', r.ctl.returns.length === 1 && r.ctl.returns[0].url === A);
    r.ctl.session = async () => ({ outcome: 'no-hello', bridgeId: null, sample: [], peersOffered: 0 });
    await r.peer._bridgeReturnTick();
    r.ctl.returns.length = 0;
    const o3 = await r.peer._bridgeReturnTick();
    check('D6 every address cooling: nothing is dialled, counted as no-address', o3 === 'no-address' && r.ctl.returns.length === 0, String(o3));
    await r.peer.stop?.();
  }

  console.log('E. the trial');
  {
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR() });
    fillTo(r, M - 1);
    const bridgeId = r.big ^ (1n << 250n);
    craft(r, 1n << 250n);                                   // the bridge's channel bound and was admitted: the table is at M
    const heldHex = toHex([...r.node.synaptome.keys()][0]);
    const cand = r.big ^ (1n << 262n) ^ (1n << 3n), candHex = toHex(cand);   // far: the gate predicts no near displacement, so only the reserved slot can carry the dial
    check('E0 the candidate is one the gate would not admit by displacement', r.peer._improveAdmits(cand) === false);
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [candHex, heldHex, r.hex, 'c-self-1'], peersOffered: 3 });
    const before = members(r);
    let routed = null;
    const origRoute = r.peer.routeMessage.bind(r.peer);
    r.peer.routeMessage = async (to, type, body, opts) => { if (type === 'mesh:signal') { routed = { to, opts }; return { consumed: true, hops: 2 }; } return origRoute(to, type, body, opts); };
    const p = r.peer._bridgeReturnTick();
    const p2 = r.peer._bridgeReturnTick();
    await wait(30);
    check('E1 at the cap, the ONE exploratory name is dialled (its slot is reserved)', r.node.synaptome.size === M && r.ctl.relay.length === 1 && r.ctl.relay[0] === candHex, `${r.node.synaptome.size} ${r.ctl.relay.join(',')}`);
    const other = r.big ^ (1n << 261n) ^ (1n << 7n);   // its own identity (the guard keys on the low 256 bits)                    // far: no near displacement is predicted
    const otherOut = await r.peer._considerCandidate(other, 'gossip');
    check('E2 any other name is still deferred', otherOut === 'deferred-deficit' && r.ctl.relay.length === 1, `${otherOut} relay ${r.ctl.relay.length} improve ${r.peer._improveAdmits(other)} avail ${r.peer._fillAvailability(true)}`);
    check('K1 a second return while one runs does not start', (await p2) === null && r.peer._brStats.skippedOverlap === 1);
    check('J1 the bridge of the running return is on service duty', r.peer.retentionOf(bridgeId).service === true);
    await r.peer._relayMeshSignal(cand, candHex, { kind: 'sdp-offer', attempt: 'a-1' });
    check('I1 a signal to the candidate is routed with the bridge as its first hop', routed !== null && routed.to === cand && Array.isArray(routed.opts?.rpath) && routed.opts.rpath[0] === toHex(bridgeId) && routed.opts.rpath[1] === candHex, JSON.stringify(routed?.opts));
    r.ctl.boundCb(cand, 'mesh-x', 'inc-1');                 // the candidate binds
    const heldNotAdmitted = !r.node.synaptome.has(cand) && members(r) === before;   // read in the same step as the bind, before the verdict
    await wait(10);
    check('E3 bound, the candidate is HELD: not a member, and no incumbent was touched', heldNotAdmitted && !r.node.synaptome.has(cand));
    const out = await p;
    check('E4 without a verdict it is released and its channel closed', out === 'released' && r.ctl.closed.some((x) => x === cand), `${out} closed ${r.ctl.closed.length}`);
    check('E5 the channel the return opened to the bridge is given back, and its table entry with it', r.ctl.closed.some((x) => x === bridgeId) && !r.node.synaptome.has(bridgeId));
    check('E6 every other incumbent is still held', before.split(',').filter((k) => k !== String(bridgeId)).every((k) => r.node.synaptome.has(BigInt(k))) && r.node.synaptome.size === M - 1);
    check('J2 after the trial the bridge is not on service duty', r.peer.retentionOf(bridgeId).service === false);
    routed = null;
    r.peer._relayReachable = async () => false;             // the own lookup cannot find it
    await r.peer._relayMeshSignal(cand, candHex, { kind: 'ice' });
    check('I2 after the trial the bridge no longer carries signals to that name', routed === null && r.peer._brVia.size === 0);
    check('E7 counted under exactly one outcome', r.peer._brStats.sessions === 1 && r.peer._brStats.outcomes.released === 1);
    await r.peer.stop?.();
  }

  console.log('M. a free slot keeps the candidate; no free slot and no verdict releases it');
  {
    let asked = 0;
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR({ decide: async () => { asked++; return 'release'; } }) });
    fillTo(r, 10);
    const bridgeId = craft(r, 1n << 250n);
    const cand = r.big ^ (1n << 262n) ^ (1n << 5n), candHex = toHex(cand);
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [candHex], peersOffered: 1 });
    const before = [...r.node.synaptome.keys()];
    const p = r.peer._bridgeReturnTick();
    await wait(30);
    r.ctl.boundCb(cand, 'mesh-m', 'inc-1');
    const out = await p;
    check('M1 with room in the table the candidate is kept, and the reach trial is not asked', out === 'promoted' && r.node.synaptome.has(cand) && asked === 0, `${out} asked ${asked}`);
    check('M2 nobody was retired for it', before.filter((k) => k !== bridgeId).every((k) => r.node.synaptome.has(k)) && r.node.synaptome.size === before.length && !r.ctl.closed.some((x) => x === cand));
    check('M3 the bridge channel the return opened is still given back', r.ctl.closed.some((x) => x === bridgeId) && !r.node.synaptome.has(bridgeId));
    await r.peer.stop?.();
    // At the cap, a NEAR candidate is one the gate would admit by retiring a
    // peer. Without a reach trial that swap must not happen.
    const r2 = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR() });
    fillTo(r2, M - 1);
    const b2 = craft(r2, 1n << 250n);
    const near = r2.big ^ (1n << 9n), nearHex = toHex(near);
    r2.ctl.session = async () => ({ outcome: 'bound', bridgeId: b2, sample: [nearHex], peersOffered: 1 });
    const before2 = members(r2);
    const p2 = r2.peer._bridgeReturnTick();
    await wait(30);
    check('M4 setup: at the cap the gate WOULD admit this candidate by a swap', r2.peer.gatePreflight(near).admit === true && r2.peer.gatePreflight(near).how === 'gate-swap', JSON.stringify(r2.peer.gatePreflight(near), (k, v) => (typeof v === 'bigint' ? 'big' : v)).slice(0, 160));
    r2.ctl.boundCb(near, 'mesh-n', 'inc-1');
    const out2 = await p2;
    check('M5 no free slot and no reach trial: released, every other incumbent kept', out2 === 'released' && before2.split(',').filter((k) => k !== String(b2)).every((k) => r2.node.synaptome.has(BigInt(k))) && r2.node.synaptome.size === M - 1 && !r2.node.synaptome.has(near) && r2.ctl.closed.some((x) => x === near), out2);
    await r2.peer.stop?.();
  }

  console.log('N. a relay without the admission gate');
  {
    const r = await makePeer(net, domain, { bridgeReturn: BR() });
    check('N0 no gate, no fill: the return is still armed and the ceiling is M − 2', r.peer._gateCfg == null && r.peer._bridgeReturnArmed() && r.peer._fillCap() === M - 2);
    fillTo(r, 10);
    const bridgeId = craft(r, 1n << 250n);
    const cand = r.big ^ (1n << 262n) ^ (1n << 13n), candHex = toHex(cand);
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [candHex], peersOffered: 1 });
    const before = [...r.node.synaptome.keys()].filter((k) => k !== bridgeId);
    const p = r.peer._bridgeReturnTick();
    await wait(30);
    r.ctl.boundCb(cand, 'mesh-u', 'inc-1');
    const out = await p;
    check('N1 below the cap the candidate is kept and nobody is retired', out === 'promoted' && r.node.synaptome.has(cand) && before.every((k) => r.node.synaptome.has(k)), out);
    await r.peer.stop?.();
    const r2 = await makePeer(net, domain, { bridgeReturn: BR() });
    fillTo(r2, M - 1);
    const b2 = craft(r2, 1n << 250n);
    const c2 = r2.big ^ (1n << 262n) ^ (1n << 14n);
    r2.ctl.session = async () => ({ outcome: 'bound', bridgeId: b2, sample: [toHex(c2)], peersOffered: 1 });
    const before2 = [...r2.node.synaptome.keys()].filter((k) => k !== b2);
    const p2 = r2.peer._bridgeReturnTick();
    await wait(30);
    r2.ctl.boundCb(c2, 'mesh-v', 'inc-1');
    const out2 = await p2;
    check('N2 at the cap it is released and every other incumbent stays', out2 === 'released' && !r2.node.synaptome.has(c2) && before2.every((k) => r2.node.synaptome.has(k)), out2);
    await r2.peer.stop?.();
  }

  console.log('P. the bridge\'s order, and the next name when one is dead');
  {
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR({ trialBindMs: 400 }) });
    fillTo(r, 10);
    const bridgeId = craft(r, 1n << 250n);
    const mk = (n) => r.big ^ (1n << 262n) ^ (1n << BigInt(n));
    const dead1 = mk(21), dead2 = mk(22), live = mk(23), fourth = mk(24);
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [toHex(dead1), toHex(dead2), toHex(live), toHex(fourth)], peersOffered: 4 });
    const p = r.peer._bridgeReturnTick();
    await wait(20);
    check('P1 the first name in the bridge\'s order is dialled first', r.ctl.relay.length === 1 && r.ctl.relay[0] === toHex(dead1), r.ctl.relay.map((x) => x.slice(-4)).join(','));
    r.peer._onNoPath(dead1, toHex(dead1), { kind: 'sdp-offer', attempt: 'a' }, 'not-sent');   // the offer found no path
    await wait(20);
    check('P2 a name whose offer found no path gives way to the next at once', r.ctl.relay.length === 2 && r.ctl.relay[1] === toHex(dead2) && r.peer._isReturnCandidate(dead2) && !r.peer._isReturnCandidate(dead1));
    check('P3 the bridge no longer carries signals for the name given up', !r.peer._brVia.has(toHex(dead1)) && r.peer._brVia.has(toHex(dead2)) && r.peer._brVia.size === 1);
    r.peer._onNoPath(dead2, toHex(dead2), { kind: 'sdp-offer', attempt: 'b' }, 'not-sent');
    await wait(20);
    check('P4 the third name is dialled', r.ctl.relay.length === 3 && r.ctl.relay[2] === toHex(live));
    r.ctl.boundCb(live, 'mesh-p', 'inc-1');
    const out = await p;
    check('P5 the name that binds is kept; the dead ones cost under a second', out === 'promoted' && r.node.synaptome.has(live) && !r.node.synaptome.has(dead1) && !r.node.synaptome.has(dead2), out);
    check('P6 the fourth name was never dialled', r.ctl.relay.length === 3 && !r.ctl.relay.includes(toHex(fourth)));
    await r.peer.stop?.();
    // Three dead names: three dials, no fourth, and the bridge channel is held to the end of the bound.
    const r2 = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR({ trialBindMs: 300 }) });
    fillTo(r2, 10);
    const b2 = craft(r2, 1n << 250n);
    const mk2 = (n) => r2.big ^ (1n << 262n) ^ (1n << BigInt(n));
    const names = [mk2(31), mk2(32), mk2(33), mk2(34)];
    r2.ctl.session = async () => ({ outcome: 'bound', bridgeId: b2, sample: names.map((x) => toHex(x)), peersOffered: 4 });
    const t0 = Date.now();
    const p2 = r2.peer._bridgeReturnTick();
    for (let i = 0; i < 3; i++) { await wait(20); r2.peer._onNoPath(names[i], toHex(names[i]), { kind: 'sdp-offer' }, 'not-sent'); }
    await wait(20);
    const heldMidway = !r2.ctl.closed.some((x) => x === b2) && r2.peer._brTrial !== null;
    const out2 = await p2;
    check('P7 at most three names in one return', r2.ctl.relay.length === 3 && !r2.ctl.relay.includes(toHex(names[3])), String(r2.ctl.relay.length));
    check('P8 with nothing bound the bridge channel is held to the end of the bound, then given back', heldMidway && out2 === 'usable-sample' && Date.now() - t0 >= 280 && r2.ctl.closed.some((x) => x === b2), `${out2} ${Date.now() - t0} held ${heldMidway}`);
    check('P9 the three bounds are one bound, not three', Date.now() - t0 < 300 + 250, String(Date.now() - t0));
    await r2.peer.stop?.();
    let threw = false; try { new AxonaPeer({ domain, node: r.node, nodeIdentity: r.id, transport: r.node.transport, bridgeReturn: { seeds: [A], maxCandidates: 0 } }); } catch { threw = true; }
    check('P10 maxCandidates outside 1..8 refuses construction', threw);
  }

  console.log('F. a verdict of promote; a bridge already held');
  {
    let asked = null;
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR({ decide: async (x) => { asked = x; return 'promote'; } }) });
    fillTo(r, M - 1);
    const bridgeId = craft(r, 1n << 250n);
    const cand = r.big ^ (1n << 11n), candHex = toHex(cand);   // near, at the cap: keeping it retires a peer, so the trial is asked
    r.ctl.session = async () => ({ outcome: 'already-held', bridgeId, sample: [candHex], peersOffered: 1 });
    const p = r.peer._bridgeReturnTick();
    await wait(30);
    r.ctl.boundCb(cand, 'mesh-y', 'inc-1');
    const out = await p;
    check('F1 the verdict is asked with the candidate and the bridge', asked !== null && asked.cand === cand && asked.bridgeId === bridgeId);
    check('F2 at the cap, a promote verdict admits the candidate through the gate, by a swap', out === 'promoted' && r.node.synaptome.has(cand) && r.node.synaptome.size === M, `${out} size ${r.node.synaptome.size}`);
    check('F3 a bridge this node already held is not closed, nor the promoted candidate', !r.ctl.closed.some((x) => x === bridgeId) && !r.ctl.closed.some((x) => x === cand));
    await r.peer.stop?.();
  }

  console.log('G. no bind inside the bound');
  {
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR() });
    fillTo(r, 10);
    const bridgeId = craft(r, 1n << 250n);
    const candHex = toHex(r.big ^ (1n << 262n) ^ (1n << 6n));
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [candHex], peersOffered: 1 });
    const before = members(r);
    const t0 = Date.now();
    const out = await r.peer._bridgeReturnTick();
    check('G1 no bind inside the trial\'s bound: counted as usable-sample', out === 'usable-sample' && Date.now() - t0 >= 140 && Date.now() - t0 < 1500, `${out} ${Date.now() - t0}`);
    check('G2 nothing was kept and the bridge channel was given back', before.split(',').filter((k) => k !== String(bridgeId)).every((k) => r.node.synaptome.has(BigInt(k))) && r.node.synaptome.size === before.split(',').length - 1 && r.ctl.closed.some((x) => x === bridgeId) && r.peer._brTrial === null && r.peer._brVia.size === 0);
    r.ctl.returns.length = 0; r.ctl.relay.length = 0;
    await r.peer._bridgeReturnTick();
    check('G3 next period the same name is not tried again (the recent set)', r.ctl.relay.length === 0 && r.peer._brStats.outcomes.hello === 1 && r.peer._brRecent.has(candHex, Date.now()) && r.peer._brRecent.size === 1, r.ctl.relay.join(','));
    await r.peer.stop?.();
  }

  console.log('H. nothing to try');
  {
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR() });
    fillTo(r, 10);
    const bridgeId = craft(r, 1n << 250n);
    const heldHex = toHex([...r.node.synaptome.keys()][0]);
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [], peersOffered: 0 });
    check('H1 an empty sample: hello, nothing dialled', (await r.peer._bridgeReturnTick()) === 'hello' && r.ctl.relay.length === 0);
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [heldHex, r.hex], peersOffered: 2 });
    check('H2 a sample of held peers and self: hello, nothing dialled', (await r.peer._bridgeReturnTick()) === 'hello' && r.ctl.relay.length === 0);
    r.ctl.connected = false;
    r.ctl.session = async () => ({ outcome: 'hello', bridgeId, sample: [hexOf(r, 94)], peersOffered: 1 });
    check('H3 no channel to the bridge: hello, nothing dialled', (await r.peer._bridgeReturnTick()) === 'hello' && r.ctl.relay.length === 0);
    r.ctl.connected = true; r.ctl.relayReturn = false;
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [hexOf(r, 95)], peersOffered: 1 });
    check('H4 a dial that could not be issued: hello, and no trial is left behind', (await r.peer._bridgeReturnTick()) === 'hello' && r.peer._brTrial === null);
    await r.peer.stop?.();
  }

  clearInterval(keepAlive); finished = true;
  console.log('S. the standing bridge (4.166.0)');
  {
    // A keeper: the return ends and the bridge STAYS, on service duty.
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR({ keepOneIn: 1 }) });
    fillTo(r, M - 4);
    const bridgeId = craft(r, 1n << 250n);                  // the return's channel to the bridge bound and was admitted
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [], peersOffered: 0 });
    const out = await r.peer._bridgeReturnTick();
    check('S1 a keeper ends its return with the bridge still in its table and its channel open', out === 'hello' && r.node.synaptome.has(bridgeId) && !r.ctl.closed.some((x) => x === bridgeId), `${out} closed ${r.ctl.closed.length}`);
    check('S2 the standing bridge is on service duty after the trial, as the first bridge is', r.peer.retentionOf(bridgeId).service === true && r.peer.retentionOf(bridgeId).any === true);
    check('S3 the status counts one standing bridge', r.peer.bridgeReturnStatus().standing === 1 && r.peer.bridgeReturnStatus().keepOneIn === 1);
    // The next return finds it held and opens nothing; nothing is released.
    r.ctl.session = async () => ({ outcome: 'already-held', bridgeId, sample: [], peersOffered: 0 });
    const out2 = await r.peer._bridgeReturnTick();
    check('S4 the next return to a bridge already held leaves it alone', (out2 === 'hello' || out2 === 'usable-sample') && r.node.synaptome.has(bridgeId) && r.ctl.closed.length === 0, String(out2));
    // The bridge restarts: its channel dies, the table entry goes, and it is no longer standing.
    r.node.synaptome.delete(bridgeId); r.ctl.connected = (x) => x !== bridgeId;   // its channel is gone too
    check('S5 a bridge that left is not counted and is not on duty', r.peer.bridgeReturnStatus().standing === 0);
    const bridge2 = craft(r, 1n << 249n);
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId: bridge2, sample: [], peersOffered: 0 });
    await r.peer._bridgeReturnTick();
    check('S6 the next return keeps the bridge that answers now, and forgets the one that left', r.node.synaptome.has(bridge2) && r.peer._brStanding.has(bridge2) && !r.peer._brStanding.has(bridgeId) && r.peer.bridgeReturnStatus().standing === 1);
    await r.peer.stop?.();
  }
  {
    // Not a keeper: unchanged, the bridge is given back.
    const r = await makePeer(net, domain, { ...ARMED, bridgeReturn: BR({ keepOneIn: 0 }) });
    fillTo(r, M - 4);
    const bridgeId = craft(r, 1n << 250n);
    r.ctl.session = async () => ({ outcome: 'bound', bridgeId, sample: [], peersOffered: 0 });
    await r.peer._bridgeReturnTick();
    check('S7 a node that is not a keeper gives the bridge back, as before', !r.node.synaptome.has(bridgeId) && r.ctl.closed.some((x) => x === bridgeId) && r.peer.bridgeReturnStatus().standing === 0);
    let threw = false; try { new AxonaPeer({ domain, node: r.node, nodeIdentity: r.id, transport: r.node.transport, bridgeReturn: { seeds: [A], keepOneIn: -1 } }); } catch { threw = true; }
    check('S8 keepOneIn outside 0..4096 is refused at construction', threw);
    await r.peer.stop?.();
  }
  {
    // The rule itself, with the default: about one node in six, per bridge.
    const { keepsBridge, BRIDGE_RETURN_DEFAULTS } = await import('../src/bridgeReturn.js');
    let seed = 99n; const rnd = () => (seed = (seed * 6364136223846793005n + 1442695040888963407n) & ((1n << 64n) - 1n));
    const ids = []; for (let i = 0; i < 4800; i++) ids.push((0x89n << 256n) | (rnd() << 128n) | (rnd() << 64n) | rnd());
    const b1 = (0xffn << 256n) | (rnd() << 64n) | rnd(), b2 = (0xffn << 256n) | (rnd() << 64n) | rnd();
    const k1 = ids.filter((x) => keepsBridge(x, b1)), k2 = ids.filter((x) => keepsBridge(x, b2));
    const both = k1.filter((x) => keepsBridge(x, b2)).length;
    check(`S9 the default is one in ${BRIDGE_RETURN_DEFAULTS.keepOneIn}: of 4,800 ids ${k1.length} keep one bridge and ${k2.length} the other (700 to 900 each)`, BRIDGE_RETURN_DEFAULTS.keepOneIn === 6 && k1.length >= 700 && k1.length <= 900 && k2.length >= 700 && k2.length <= 900);
    check(`S10 the keepers of one bridge are not the keepers of another: ${both} keep both (80 to 190)`, both >= 80 && both <= 190);
    check('S11 the answer is the same at every return, 0 keeps none, 1 keeps all', keepsBridge(ids[0], b1) === keepsBridge(ids[0], b1) && ids.slice(0, 50).every((x) => keepsBridge(x, b1, 0) === false && keepsBridge(x, b1, 1) === true));
    let misses = 0; for (let t = 0; t < 400; t++) { const g = []; for (let i = 0; i < 48; i++) g.push(ids[(t * 11 + i * 97) % ids.length]); if (!g.some((x) => keepsBridge(x, b1))) misses++; }
    check(`S12 a fleet of 48 has at least one keeper of a bridge in 400 of 400 draws (${400 - misses})`, misses === 0);
  }

  console.log('T. a lost bridge is returned to first (4.167.0)');
  {
    const { BridgeReturnPlan } = await import('../src/bridgeReturn.js');
    const plan = new BridgeReturnPlan({ seeds: [A, B], firstBridgeUrl: A, periodMs: 60_000 });
    const none = () => 0, last = () => 0.999;
    check('T1 without `held` the old rule stands: the other seed, the first bridge as fallback', JSON.stringify(plan.pick(0, none)) === JSON.stringify([B, A]));
    check('T2 every bridge held: the old rule stands', JSON.stringify(plan.pick(0, none, { held: () => true })) === JSON.stringify([B, A]));
    check('T3 the FIRST bridge lost and the other held: the first bridge is picked', JSON.stringify(plan.pick(0, none, { held: (u) => u === B })) === JSON.stringify([A, B]) && JSON.stringify(plan.pick(0, last, { held: (u) => u === B })) === JSON.stringify([A, B]));
    check('T4 the other bridge lost and the first held: the other is picked', plan.pick(0, none, { held: (u) => u === A })[0] === B);
    check('T5 both lost: one at random, the other as fallback', JSON.stringify(plan.pick(0, none, { held: () => false })) === JSON.stringify([A, B]) && JSON.stringify(plan.pick(0, last, { held: () => false })) === JSON.stringify([B, A]));
    plan.recordFailure(A, 0);
    check('T6 a lost bridge that is cooling is not picked', plan.pick(1, none, { held: (u) => u === B })[0] === B);
    // On the peer: the first bridge restarted, so the transport's id for it is no longer in the table.
    const r = await makePeer(net, domain, { ...ARMED, realHeld: true, bridgeReturn: BR({ keepOneIn: 1 }) });
    fillTo(r, M - 6);
    const bridgeB = craft(r, 1n << 251n);
    r.ctl.session = async (o) => ({ outcome: o.url === B ? 'already-held' : 'bound', bridgeId: o.url === B ? bridgeB : (r.big ^ (1n << 252n)), sample: [], peersOffered: 0 });
    r.peer._brUrlId.set(B, bridgeB);                         // an earlier return learned who answers at B, and B is held
    r.ctl.returns.length = 0;
    await r.peer._bridgeReturnTick();
    check('T7 the peer returns to its first bridge when that is the one it does not hold', r.ctl.returns.length >= 1 && r.ctl.returns[0].url === A, r.ctl.returns.map((x) => x.url).join(','));
    check('T8 and learns which node answers at that address', r.peer._brUrlId.get(A) === (r.big ^ (1n << 252n)));
    // The keeper keeps a bridge whose channel is up and whose table entry is not written yet.
    check('T9 a keeper keeps a bridge whose channel is up before its table entry exists', r.peer._brStanding.has(r.big ^ (1n << 252n)) && !r.ctl.closed.some((x) => x === (r.big ^ (1n << 252n))));
    await r.peer.stop?.();
  }

  console.log('U. every node checks in (4.168.0)');
  {
    // makePeer builds the peer after the transport, so the stand-in's address is set through opts.
    const mk = async (ctlPatch, opts) => {
      const id = await createNodeIdentity({ lat: 40.7, lng: -74.0 });
      const sim = simTransport({ network: net, identity: id, heartbeatMs: 0 });
      await sim.start(id.id);
      const transport = new Proxy(sim, { get(target, prop, recv) {
        if (prop === 'bridgeUrl') return ctlPatch.bridgeUrl;
        if (prop === 'bridgeReturn') return ctlPatch.hasReturn === false ? undefined : (async () => ({ outcome: 'no-hello', bridgeId: null, sample: [], peersOffered: 0 }));
        const v = Reflect.get(target, prop, recv); return typeof v === 'function' ? v.bind(target) : v;
      } });
      const node = new NeuronNode({ id: fromHex(id.id), lat: 40.7, lng: -74.0 });
      node.transport = transport;
      return new AxonaPeer({ domain, node, nodeIdentity: id, transport, ...opts });
    };
    const p1 = await mk({ bridgeUrl: A }, {});
    check('U1 no option, a transport that names its bridge and can return: armed, that bridge its one address', p1._bridgeReturnArmed() === true && p1.bridgeReturnStatus().plan.firstBridgeUrl === A && p1.bridgeReturnStatus().plan.seeds === 0 && p1.bridgeReturnStatus().periodMs === 20 * 60 * 1000);
    const p2 = await mk({ bridgeUrl: A }, { bridgeReturn: false });
    check('U2 bridgeReturn:false turns it off', p2._bridgeReturnArmed() === false && p2.bridgeReturnStatus() === null);
    const p3 = await mk({ bridgeUrl: null }, {});
    check('U3 a transport with no bridge (mesh-only, the simulator) is not armed', p3._bridgeReturnArmed() === false);
    const p4 = await mk({ bridgeUrl: A, hasReturn: false }, {});
    check('U4 a transport that cannot run a return session is not armed', p4._bridgeReturnArmed() === false);
    const p5 = await mk({ bridgeUrl: A }, { bridgeReturn: { seeds: [B], firstBridgeUrl: A, periodMs: 60_000 } });
    check('U5 an explicit option still rules', p5.bridgeReturnStatus().plan.seeds === 1 && p5.bridgeReturnStatus().periodMs === 60_000);
    const p6 = await mk({ bridgeUrl: 'http://not-a-socket' }, {});
    check('U6 an address that is not ws(s) does not arm and does not throw', p6._bridgeReturnArmed() === false);
    const src = (await import('node:fs')).readFileSync(new URL('../src/transport/web/index.js', import.meta.url), 'utf8');
    check('U7 the web transport exposes its bridge address, null when mesh-only', /defineProperty\(composite, 'bridgeUrl'/.test(src) && /mesh-only\.invalid'\) \? bridgeUrl : null/.test(src));
  }

  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})();
