// =====================================================================
// fence_serve_floor_two.mjs — the R4 serve floor is two bound mesh links (4.172.0).
//
// David 2026-12-11: "keep the gate only for nodes with less than two mesh links.
// ... at least two links. That means that node has redundancy - the in messages
// would rarely be routed back the way it came."
//
// The defect (issue 78, Howard's three-host region): the serve floor was the
// graduation floor, 3. A host in a three-host region holds at most two host
// links, so between alert-bot sessions two of the three hosts read incapable.
// A walk reaching the topic's closest host was handed on; the one capable host
// still saw a closer host, forwarded to it, and the walk ended at the bridge,
// which holds no topic. The subscriber's SUB never landed (y2, 2026-12-11: the
// capable host forwarded the walk back to an incapable one 7,866 times).
//
// Cases:
//   1  the real web composite's servingCapable(), default options: 0 and 1 bound
//      mesh links → false; 2 and 3 → true
//   2  an explicit serveMeshFloor still governs (3: two links → false)
//   3  graduationMeshFloor's default is still 3 (the floor for releasing the
//      bridge socket is a different question and did not move)
//   4  routing, the issue-78 topology on real AxonaPeers: hosts H1 < H2 < H3 by
//      distance to the topic, H1 and H2 unlinked, each host's capability read
//      from its link count against the floor of 2. The walk from a subscriber
//      ends at H1, the closest host; with the old floor of 3 it ended at the
//      bridge-region node
//
// Mutant run by hand on 2026-12-11: restore `serveMeshFloor = null` with the
// graduation fallback → case 1 fails ([false,false,false,true]). Case 4 sets each
// host's capability from the floor itself, so it shows the routing at both floors
// whatever the transport default is.
//
// Run: node test/fence_serve_floor_two.mjs
// =====================================================================
import { readFileSync }             from 'node:fs';
import { webTransport }             from '../src/transport/web/index.js';
import { AxonaPeer }                from '../src/dht/AxonaPeer.js';
import { AxonaDomain }              from '../src/dht/AxonaDomain.js';
import { NeuronNode }               from '../src/dht/NeuronNode.js';
import { Synapse }                  from '../src/dht/Synapse.js';
import { SimNetwork, simTransport } from '../src/transport/sim/index.js';
import { createNodeIdentity }       from '../src/identity/index.js';
import { fromHex, clz264 }          from '../src/utils/hexid.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

class FakeWebSocket {
  constructor(url) { this.url = url; this.sent = []; this._l = new Map(); this.readyState = 0; }
  addEventListener(t, h) { if (!this._l.has(t)) this._l.set(t, new Set()); this._l.get(t).add(h); }
  send(d) { this.sent.push(d); }
  close() { this.readyState = 3; }
}
const withLinks = (t, n) => { t.webrtc.boundPeers = () => Array.from({ length: n }, (_, i) => BigInt(i + 1)); };

async function makePeer(net, domain, lat, lng, region) {
  const id = await createNodeIdentity({ lat, lng, ...(region ? { region } : {}) });
  const transport = simTransport({ network: net, identity: id, heartbeatMs: 0 });
  await transport.start(id.id);
  const node = new NeuronNode({ id: fromHex(id.id), lat, lng });
  node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport });
  await peer.start();
  return { peer, id, transport, node, big: fromHex(id.id), hex: id.id, links: 0 };
}
function synapse(a, b) {
  const syn = new Synapse({ peerId: b.big, latencyMs: 10, stratum: clz264(a.big ^ b.big) });
  syn.weight = 0.9; syn.inertia = 0; syn._addedBy = 'fence'; a.node.synaptome.set(b.big, syn);
}
async function link(a, b) { await a.transport.openConnection(b.hex); synapse(a, b); synapse(b, a); a.links++; b.links++; }

(async () => {
  console.log('fence_serve_floor_two: the R4 serve floor is two bound mesh links');
  const idn = await createNodeIdentity({ lat: 40.71, lng: -74.0 });

  // 1. default options
  {
    const t = webTransport({ bridgeUrl: 'wss://test.example', identity: idn, WebSocketImpl: FakeWebSocket, reconnect: false });
    const got = [0, 1, 2, 3].map((n) => { withLinks(t, n); return t.servingCapable(); });
    check('1 default floor: 0 and 1 links cannot serve, 2 and 3 can', JSON.stringify(got) === JSON.stringify([false, false, true, true]), JSON.stringify(got));
  }
  // 2. explicit floor
  {
    const t = webTransport({ bridgeUrl: 'wss://test.example', identity: idn, WebSocketImpl: FakeWebSocket, reconnect: false, serveMeshFloor: 3 });
    const got = [2, 3].map((n) => { withLinks(t, n); return t.servingCapable(); });
    check('2 an explicit serveMeshFloor of 3 still governs: 2 links cannot serve, 3 can', JSON.stringify(got) === JSON.stringify([false, true]), JSON.stringify(got));
  }
  // 3. graduation floor unchanged
  {
    const src = readFileSync(new URL('../src/transport/web/index.js', import.meta.url), 'utf8');
    check('3 graduationMeshFloor default is still 3', /\n\s*graduationMeshFloor = 3,/.test(src));
  }
  // 4. routing in the issue-78 topology
  {
    const domain = new AxonaDomain({ LOOKAHEAD_MS: 300 });
    const net = new SimNetwork();
    const hosts = []; for (let i = 0; i < 3; i++) hosts.push(await makePeer(net, domain, 40 + i * 0.01, -74));
    const T = hosts[0].big ^ 0xabcn;
    hosts.sort((x, y) => ((x.big ^ T) < (y.big ^ T) ? -1 : 1));
    const [H1, H2, H3] = hosts;
    const BR = await makePeer(net, domain, 39, -77, 'bridge');
    const S = await makePeer(net, domain, 30, -90);
    for (const [a, b] of [[H1, H3], [H2, H3], [S, H1], [S, H2], [S, H3]]) await link(a, b);
    for (const h of [H1, H2, H3, S]) { await h.transport.openConnection(BR.hex); synapse(h, BR); synapse(BR, h); }   // the bridge: a socket, not a mesh link
    await wait(30);
    const byFloor = (floor) => { for (const p of [H1, H2, H3, S]) { const n = p.links; p.transport.servingCapable = () => n >= floor; } BR.transport.servingCapable = () => true; };
    const names = new Map([[H1.big, 'H1'], [H2.big, 'H2'], [H3.big, 'H3'], [BR.big, 'BR'], [S.big, 'S']]);

    byFloor(3);
    const old = await S.peer.routeMessage(T, 'fence:noop', {});
    byFloor(2);
    const now = await S.peer.routeMessage(T, 'fence:noop', {});
    check(`4 links H1 ${H1.links}, H2 ${H2.links}, H3 ${H3.links}: every host has two`, H1.links === 2 && H2.links === 2 && H3.links === 3, '');
    check('4 at the old floor of 3 the walk does not end at a host (the issue-78 defect, for contrast)', !['H1', 'H2', 'H3'].includes(names.get(old?.atNode)), JSON.stringify({ ...old, atNode: names.get(old?.atNode) }));
    check('4 at the floor of 2 the walk ends terminal at H1, the closest host', now?.terminal === true && now.atNode === H1.big, JSON.stringify({ ...now, atNode: names.get(now?.atNode) }));
    for (const p of [H1, H2, H3, BR, S]) { try { await p.peer.stop?.(); } catch {} try { await p.transport.stop(); } catch {} }
  }

  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})().catch((err) => { console.error(err); process.exit(1); });
