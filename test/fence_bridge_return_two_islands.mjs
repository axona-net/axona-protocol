#!/usr/bin/env node
// fence_bridge_return_two_islands — 4.163.0. Check 20 of Bridge-Return v0.4,
// on the sim network: TWO ISLANDS of real AxonaPeers, each whole by every
// test its own nodes run, no edge between them, each with its own bridge.
//
// What is real here: the peers, their tables, the admission gate, the fill's
// ceiling, the return tick and its trial, and the lookups. What is stood in:
// the web transport's return session (the sim has no sockets). The stand-in
// opens a sim channel to the other island's bridge and returns that bridge's
// table as the sample, which is what a real session yields.
//
//   A. BEFORE. Two components. A lookup from one island for a node of the
//      other does not find it.
//   B. ONE RETURN by ONE node, through the other island's bridge: one
//      component. The channel to the bridge is given back; the edge that
//      joins the islands is a peer-to-peer edge and it stays.
//   C. A lookup from ANOTHER node of the first island now finds a node of
//      the second, and one from the second finds a node of the first.
//   D. NOBODY WAS RETIRED: every edge that existed before still exists.
//   E. REFUSALS (check 20). A sample entry that is gone from the network:
//      nothing is kept, every incumbent stays. A return through the node's
//      OWN bridge, whose sample is its own island: nothing is dialled.
//   F. With the option off, the same node's tick does nothing and the
//      islands stay apart.
import { AxonaPeer }                from '../src/dht/AxonaPeer.js';
import { AxonaDomain }              from '../src/dht/AxonaDomain.js';
import { NeuronNode }               from '../src/dht/NeuronNode.js';
import { SimNetwork, simTransport } from '../src/transport/sim/index.js';
import { createNodeIdentity }       from '../src/identity/index.js';
import { fromHex, toHex }           from '../src/utils/hexid.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const keepAlive = setInterval(() => {}, 1000);
let finished = false;
process.on('exit', (code) => { if (!finished && code === 0) { console.log('  ✗ the fence ended before its last section'); process.exitCode = 1; } });

const ARMED = { synaptomeMaintain: { kNear: 5, maxPerTick: 3, kCache: 8, pPending: 2, directoryMs: 1000 }, attemptGuard: {}, admissionGate: { kNear: 5, sparseFloor: 2, closeGraceMs: 60000 } };
const URL_A = 'wss://bridge-a.example', URL_B = 'wss://bridge-b.example';
const bridges = new Map();                 // url → rec

async function makePeer(net, domain, lat, lng, opts = {}, firstUrl = null) {
  const id = await createNodeIdentity({ lat, lng });
  const sim = simTransport({ network: net, identity: id, heartbeatMs: 0 });
  await sim.start(id.id);
  const ctl = { returns: [], sampleOverride: null, closed: [], opened: [] };
  // The stand-in for the web transport's return session, set ON the sim
  // transport itself. A Proxy around it would hide the transport's dispatch
  // capability from the peer, and the peer would install no routing
  // handlers: every lookup in this fence would fail for that reason alone.
  const target = sim;
  sim.bridgeReturn = async ({ url }) => {
    ctl.returns.push(url);
    const b = bridges.get(url);
    if (!b) return { outcome: 'no-hello', url, ms: 1, bridgeId: null, sample: [], peersOffered: 0 };
    const held = target.isConnected(b.big);
    if (!held) { let ok = false; try { ok = await target.openConnection(b.big); } catch { ok = false; } if (!ok) return { outcome: 'hello', url, ms: 1, bridgeId: b.big, sample: [], peersOffered: 0 }; ctl.opened.push(b.big); }
    const sample = ctl.sampleOverride ?? [...b.node.synaptome.keys()].map((k) => toHex(k));
    return { outcome: held ? 'already-held' : 'bound', url, ms: 1, bridgeId: b.big, sample, peersOffered: sample.length };
  };
  // 4.167.0: the web transport names the node behind its first bridge (bridgeNodeIdBig); the return's
  // pick reads it to tell whether that bridge is still held. The stand-in does the same.
  Object.defineProperty(sim, 'bridgeNodeIdBig', { configurable: true, get: () => (firstUrl ? (bridges.get(firstUrl)?.big ?? null) : null) });
  const origClose = sim.closeConnection.bind(sim);
  sim.closeConnection = async (x) => { ctl.closed.push(x); return origClose(x); };
  const transport = sim;
  const node = new NeuronNode({ id: fromHex(id.id), lat, lng });
  node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport, ...opts });
  if (opts.admissionGate) peer._requireAxonaManager('fence');
  await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }
  if (peer._brTimer) { clearTimeout(peer._brTimer); peer._brTimer = null; }       // the fence drives the tick
  return { peer, id, node, sim, big: fromHex(id.id), hex: id.id, ctl, firstUrl };
}
const BR = (first) => ({ keepOneIn: 0,  seeds: [URL_A, URL_B], firstBridgeUrl: first, periodMs: 60_000, sessionMs: 2000, trialBindMs: 500, phaseMs: 0 });   // keepOneIn 0: these scenes fence returns that give the bridge back; the keeper is fenced in fence_bridge_return_peer N

async function link(a, b) { try { await a.sim.openConnection(b.big); } catch { /* reported by the checks */ } }
function components(recs) {
  const idx = new Map(recs.map((r, i) => [r.big, i]));
  const parent = recs.map((_, i) => i);
  const find = (x) => (parent[x] === x ? x : (parent[x] = find(parent[x])));
  for (const r of recs) for (const k of r.node.synaptome.keys()) { const j = idx.get(typeof k === 'bigint' ? k : fromHex(k)); if (j !== undefined) parent[find(idx.get(r.big))] = find(j); }
  return new Set(recs.map((_, i) => find(i))).size;
}
const edges = (recs) => { const idx = new Set(recs.map((r) => r.big)); const out = new Set(); for (const r of recs) for (const k of r.node.synaptome.keys()) if (idx.has(k)) out.add(`${r.big}>${k}`); return out; };
// noCache: a found walk must not dial its target. On the sim any dial succeeds, which a split network does not allow.
const found = async (from, to) => { try { const r = await Promise.race([from.peer.lookup(to.big, { noCache: true }), wait(4000).then(() => null)]); return !!r && (r.found === true || (r.path || []).some((p) => p === to.big)); } catch { return false; } };

(async () => {
  console.log('fence_bridge_return_two_islands: one return joins two islands, and retires nobody');
  const domain = new AxonaDomain();
  const net = new SimNetwork();
  const N = 6;

  const bridgeA = await makePeer(net, domain, 40.7, -74.0, { ...ARMED });
  const bridgeB = await makePeer(net, domain, 37.8, -122.4, { ...ARMED });
  bridges.set(URL_A, bridgeA); bridges.set(URL_B, bridgeB);
  const A = [], B = [];
  for (let i = 0; i < N; i++) A.push(await makePeer(net, domain, 40.7 + i * 0.01, -74.0, { ...ARMED, bridgeReturn: BR(URL_A) }, URL_A));
  for (let i = 0; i < N; i++) B.push(await makePeer(net, domain, 37.8 + i * 0.01, -122.4, { ...ARMED, bridgeReturn: BR(URL_B) }, URL_B));
  for (const [isl, br] of [[A, bridgeA], [B, bridgeB]]) {
    for (const m of isl) await link(m, br);
    for (let i = 0; i < isl.length; i++) for (let j = i + 1; j < isl.length; j++) await link(isl[i], isl[j]);
  }
  await wait(50);
  const all = [...A, ...B];

  console.log('A. before');
  check('A1 each island is whole: every member holds its 5 island peers and its bridge', all.every((r) => r.node.synaptome.size === N), all.map((r) => r.node.synaptome.size).join(','));
  check('A2 two components, no edge between them', components(all) === 2, String(components(all)));
  check('A0 lookups work inside an island (the fixture routes at all)', (await found(A[1], A[4])) === true && (await found(B[5], B[0])) === true);
  check('A3 a lookup from island A does not find a node of island B', (await found(A[1], B[3])) === false);
  check('A4 the lookup itself joined nothing', components(all) === 2, String(components(all)));
  const edgesBefore = edges(all);

  console.log('F. with the option off, nothing happens');
  {
    const off = await makePeer(net, domain, 40.75, -74.0, { ...ARMED });
    for (const m of A) await link(off, m);
    const t = await off.peer._bridgeReturnTick();
    check('F1 an unarmed node\'s tick does nothing', t === null && off.ctl.returns.length === 0 && components(all) === 2, `${t} returns ${off.ctl.returns.length} components ${components(all)}`);
  }

  console.log('E. refusals');
  {
    // A sample entry that is gone from the network.
    const ghost = toHex(A[2].big ^ (1n << 200n) ^ (1n << 17n));
    A[2].ctl.sampleOverride = [ghost];
    const before = edges(all).size, size = A[2].node.synaptome.size;
    const out = await A[2].peer._bridgeReturnTick();
    check('E1 a sample entry that is gone: nothing is kept, every incumbent stays', (out === 'hello' || out === 'usable-sample') && A[2].node.synaptome.size === size && !A[2].node.synaptome.has(bridgeB.big) && edges(all).size === before && components(all) === 2, `${out} size ${A[2].node.synaptome.size}/${size} edges ${edges(all).size}/${before} comps ${components(all)}`);
    A[2].ctl.sampleOverride = null;
    // A return through the node's OWN bridge: the sample is its own island.
    const solo = await makePeer(net, domain, 40.76, -74.0, { ...ARMED, bridgeReturn: { ...BR(URL_A), seeds: [URL_A] } }, URL_A);
    await link(solo, bridgeA); for (const m of A) await link(solo, m);
    await wait(20);
    const sz = solo.node.synaptome.size;
    const out2 = await solo.peer._bridgeReturnTick();
    check('E2 a return through the node\'s own bridge, whose sample it already holds: nothing dialled, nothing changed', out2 === 'hello' && solo.node.synaptome.size === sz && solo.node.synaptome.has(bridgeA.big) && components(all) === 2, `${out2} ${solo.node.synaptome.size}/${sz} comps ${components(all)}`);
  }

  console.log('B. one return by one node');
  const r0 = A[0];
  const sizeBefore = r0.node.synaptome.size;
  const out = await r0.peer._bridgeReturnTick();
  await wait(50);
  check('B1 the pick was the OTHER island\'s bridge, never its own', r0.ctl.returns.length === 1 && r0.ctl.returns[0] === URL_B, r0.ctl.returns.join(','));
  check('B2 the candidate fitted a free slot and was kept', out === 'promoted' && r0.node.synaptome.size === sizeBefore + 1, `${out} ${r0.node.synaptome.size}`);
  const crossed = [...r0.node.synaptome.keys()].filter((k) => B.some((b) => b.big === k));
  check('B3 the new peer is a member of island B', crossed.length >= 1, String(crossed.length));
  check('B4 the channel to the other bridge was given back', r0.ctl.closed.some((x) => x === bridgeB.big) && !r0.sim.isConnected(bridgeB.big));
  check('B5 ONE component', components(all) === 1, String(components(all)));

  console.log('C. every node returns once; lookups cross both ways');
  // One edge makes one component, and a greedy walk does not always find it:
  // it is found only from a node whose closest peer to the target is the
  // node that holds the edge. On a real fleet every relay returns each
  // period, so each gets its own edge.
  const firstCross = { ab: await found(A[1], B[3]), ba: await found(B[4], A[5]) };
  check('C0 after ONE return a lookup crosses in each direction', firstCross.ab === true && firstCross.ba === true, JSON.stringify(firstCross));
  const outs = [];
  for (const r of all) if (r !== r0) outs.push(await r.peer._bridgeReturnTick());
  await wait(50);
  const crossEdges = [...edges(all)].filter((e) => { const [x, y] = e.split('>').map(BigInt); return A.some((a) => a.big === x) !== A.some((a) => a.big === y); }).length;
  check('C1 every other node\'s return kept a peer or found nothing new to try', outs.every((o) => o === 'promoted' || o === 'hello'), outs.join(','));
  // The kernel's ordinary gossip also spreads a new contact, so the tables are
  // not asserted peer by peer. What a return must do is asserted.
  const holdsCross = all.filter((r) => [...r.node.synaptome.keys()].some((k) => (A.includes(r) ? B : A).some((o) => o.big === k))).length;
  check('C2 at least one edge crosses for every two nodes, and most nodes hold a peer across', crossEdges >= N && holdsCross >= N, `cross edges ${crossEdges}, nodes holding a cross peer ${holdsCross} of ${all.length}`);
  let ab = 0, ba = 0;
  for (let i = 0; i < N; i++) { if (await found(A[i], B[(i + 2) % N])) ab++; if (await found(B[i], A[(i + 3) % N])) ba++; }
  check('C3 lookups from island A find their target in island B, 6 of 6', ab === N, `${ab} of ${N}`);
  check('C4 lookups from island B find their target in island A, 6 of 6', ba === N, `${ba} of ${N}`);
  check('C5 still one component, and every return that opened a channel to a bridge gave it back', components(all) === 1 && all.every((r) => r.ctl.opened.every((b) => r.ctl.closed.some((x) => x === b))), `components ${components(all)}`);

  console.log('D. nobody was retired');
  const edgesAfter = edges(all);
  check('D1 every edge that existed before still exists', [...edgesBefore].every((e) => edgesAfter.has(e)), `${[...edgesBefore].filter((e) => !edgesAfter.has(e)).length} lost`);
  check('D2 the stats say one promoted return on that node', r0.peer.bridgeReturnStatus().stats.outcomes.promoted === 1 && r0.peer.bridgeReturnStatus().stats.sessions === 1);

  clearInterval(keepAlive); finished = true;
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})();
