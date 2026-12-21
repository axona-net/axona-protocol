#!/usr/bin/env node
// =====================================================================
// fence_env_gated_disconnect.mjs — Environment-Gated Disconnect v0.2, the
// isolated client prototype (axona-docs fd0f9f0; Orion c2748669, 58f9e6f4,
// 8c5c486f; Aster aceddf45, 75bc4b84, 233d2c56; built on David's word
// 2026-12-21). Real AxonaPeers on a SimNetwork: an anchor that stays up and
// roots a topic, and a managed client session whose connect() mints a fresh
// transport identity per generation.
//   [A] start: generation 1, a fresh id, subscriptions started by the app;
//       whenRegistered and whenSeated both report for generation 1.
//   [B] urgent loss (page-freeze): onStopSubscriptions fires BEFORE the close
//       resolves; closeUrgent sends nothing and is fast; a pending pull settles
//       'aborted'; onDisconnected fires after the peer has stopped.
//   [C] ready again (page-resume): ONE reconnect, generation 2, a new node id.
//   [D] an old generation finishing late: generation 2's onStartSubscriptions
//       resolves after generation 3 has begun. whenRegistered(2) is 'aborted'
//       and generation 3 is not marked seated by it.
//   [E] partial timeout: one topic seats, one never does; only the seated
//       topic's outbox item is flushed.
//   [F] orderly loss (visibility-hidden): leave() honours its hard deadline
//       and reports it.
//   [F2] the hard deadline overrides the handoff's 2 s floor: a handoff that
//       never ends is cut off at the deadline; without one, the floor stands.
//   [G] flap: loss and ready alternate quickly; reconnects coalesce and the
//       re-entry backoff grows.
//   [H] the monitor's clock classification: a stall and a backward clock step
//       are diagnostic only; a wall jump ahead of the monotonic clock is a
//       suspend, and two good ticks clear it.
// Run: node test/fence_env_gated_disconnect.mjs
// =====================================================================
import {
  AxonaPeer, AxonaDomain, NeuronNode, Synapse, SimNetwork, simTransport,
  createNodeIdentity, createAuthorIdentity, clz264,
} from '../src/index.js';
import { createManagedSession } from '../src/session.js';
import { EnvironmentMonitor } from '../src/runtime/EnvironmentMonitor.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const keepAlive = setInterval(() => {}, 1000);
// A guard removed can make the fixture WAIT FOR EVER (a pull never settled, a
// seat poll that never ends). That is a failure, not a hang: the watchdog exits 1.
const watchdog = setTimeout(() => { console.log('  ✗ WATCHDOG: the fixture did not finish within 90 s'); process.exit(1); }, 90_000);
console.log('fence_env_gated_disconnect: a client that cannot serve leaves at once and returns as someone new');

const LAT = 38, LNG = -77;
const net = new SimNetwork(), domain = new AxonaDomain();
async function makePeer() {
  const identity = await createNodeIdentity({ lat: LAT, lng: LNG, extractable: false });
  const transport = simTransport({ network: net, identity, heartbeatMs: 0 });
  await transport.start(identity.id);
  const node = new NeuronNode({ id: BigInt('0x' + identity.id), lat: LAT, lng: LNG });
  node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: identity, transport });
  await peer.start();
  peer._requireAxonaManager?.('env-fence');
  return { peer, node, hex: identity.id, big: node.id };
}
async function link(a, b) {
  const s1 = new Synapse({ peerId: b.big, latencyMs: 1, stratum: clz264(a.big ^ b.big) }); s1.weight = 0.5; s1.inertia = 0; a.node.synaptome.set(b.big, s1);
  const s2 = new Synapse({ peerId: a.big, latencyMs: 1, stratum: clz264(b.big ^ a.big) }); s2.weight = 0.5; s2.inertia = 0; b.node.synaptome.set(a.big, s2);
  await a.peer._transport.openConnection(b.hex);
}

const anchor = await makePeer();
const author = await createAuthorIdentity();
const T = { region: 'useast', name: `env-fence-${Math.floor(Math.random() * 1e9)}` };
await anchor.peer.pub(T, { hello: 1 }, { signWith: author });
await wait(200);

// A monitor driven by hand, with fake clocks for [H].
const clock = { wall: 1_000_000, mono: 1_000_000 };
const monitor = new EnvironmentMonitor({ now: () => clock.wall, mono: () => clock.mono });
const events = [];
let slowStartGen = null, releaseSlow = null;
const ids = [];
const session = createManagedSession({
  monitor, backoffMinMs: 20, backoffMaxMs: 200, flapWindowMs: 30_000, leaveHardDeadlineMs: 400, seatPollMs: 50,
  connect: async ({ gen }) => { const c = await makePeer(); await link(c, anchor); ids.push(c.hex); events.push(['connect', gen]); return c.peer; },
  onStopSubscriptions: (e) => events.push(['stop', e.sessionGen, e.urgent]),
  onStartSubscriptions: async ({ peer, sessionGen, nodeIdChanged, signal }) => {
    events.push(['start', sessionGen, nodeIdChanged]);
    if (sessionGen === slowStartGen) await new Promise((r) => { releaseSlow = r; });
    if (signal.aborted) return;
    await peer.sub(T, () => {}, { since: 'latest' });
  },
  onDisconnected: (e) => events.push(['disconnected', e.sessionGen, e.report?.handoff, e.peerStopped]),
});

{ // A
  const g = await session.start();
  const reg = await session.whenRegistered(g);
  const seat = await session.whenSeated(g, { topics: [T], timeoutMs: 3000 });
  check('A start: generation 1 under a fresh id, the app started its subscription', g === 1 && events.some((e) => e[0] === 'start' && e[1] === 1 && e[2] === true), JSON.stringify(events));
  check('A whenRegistered(1) is "registered" and whenSeated(1) is "seated" for the topic', reg === 'registered' && seat.status === 'seated' && seat.seated.length === 1, JSON.stringify({ reg, seat }));
}
{ // B
  const peer1 = session.peer;
  const am = peer1._requireAxonaManager('env-fence');
  // A read nobody will answer: its send is held, so it is pending when the freeze lands.
  am._send = () => {};
  const pull = am.requestPull(1n << 200n, null, { timeoutMs: 30_000 });
  const pendingAtFreeze = am._pending.size;
  events.length = 0;
  const t0 = Date.now();
  monitor.signal('page-freeze');
  const stopIdx = events.findIndex((e) => e[0] === 'stop');
  await wait(50);
  const out = await pull;
  const dis = session.history.at(-1);
  check('B onStopSubscriptions fires synchronously, before the close resolves', stopIdx === 0 && events[0][1] === 1 && events[0][2] === true, JSON.stringify(events));
  check('B closeUrgent: handoff skipped, nothing awaited on the wire, a pending pull settles "aborted"',
    pendingAtFreeze === 1 && dis?.report?.handoff === 'skipped-urgent' && dis.report.elapsedMs < 200 && dis.report.pullsAborted === 1 && out?.kind === 'aborted' && am._pending.size === 0, JSON.stringify({ pendingAtFreeze, report: dis?.report, out, ms: Date.now() - t0 }));
  check('B onDisconnected fires after the peer has stopped, and the session holds no peer', events.some((e) => e[0] === 'disconnected' && e[1] === 1) && peer1._started === false && session.peer === null, JSON.stringify(events));
}
{ // C
  events.length = 0;
  monitor.signal('page-resume');
  await wait(400);
  await session.whenRegistered(session.gen);
  check('C ready again: ONE reconnect, generation 2, under a new node id', session.gen === 2 && events.filter((e) => e[0] === 'connect').length === 1 && ids.length === 2 && ids[0] !== ids[1] && events.some((e) => e[0] === 'start' && e[1] === 2 && e[2] === true), JSON.stringify({ gen: session.gen, events }));
}
{ // D
  slowStartGen = 3;
  monitor.signal('page-freeze'); await wait(50);
  monitor.signal('page-resume'); await wait(400);          // generation 3 begins, its start is held
  const g3 = session.gen;
  monitor.signal('page-freeze'); await wait(50);
  slowStartGen = null;
  monitor.signal('page-resume'); await wait(500);          // generation 4 begins and registers
  const g4 = session.gen;
  releaseSlow?.();                                         // generation 3's start finishes, late
  await wait(50);
  const r3 = await session.whenRegistered(g3), r4 = await session.whenRegistered(g4);
  const seat3 = await session.whenSeated(g3, { topics: [T], timeoutMs: 200 });
  check('D an old generation finishing late is "aborted", never registered', g3 === 3 && g4 === 4 && r3 === 'aborted' && r4 === 'registered', JSON.stringify({ g3, g4, r3, r4 }));
  check('D whenSeated for the old generation answers "aborted", not "seated"; the current generation is 4', seat3.status === 'aborted' && session.isCurrentGen(4) && !session.isCurrentGen(3), JSON.stringify(seat3));
}
{ // E
  const absent = { region: 'useast', name: `env-fence-absent-${Math.floor(Math.random() * 1e9)}` };
  const outbox = [{ topic: T, body: 'a' }, { topic: absent, body: 'b' }];
  const seat = await session.whenSeated(session.gen, { topics: [T, absent], timeoutMs: 400 });
  const flush = outbox.filter((o) => seat.seated.includes(o.topic));
  check('E partial timeout: the subscribed topic is seated, the one never subscribed times out', seat.status === 'partial-timeout' && seat.seated.length === 1 && seat.timedOut.length === 1, JSON.stringify(seat));
  check('E only the seated topic\'s outbox item is flushed', flush.length === 1 && flush[0].body === 'a', JSON.stringify(flush.map((o) => o.body)));
}
{ // F
  events.length = 0;
  const t0 = Date.now(), h0 = session.history.length;
  monitor.signal('visibility-hidden');
  while (session.history.length === h0 && Date.now() - t0 < 3000) await wait(50);   // this close, not an older one
  const dis = session.history.at(-1);
  check('F orderly loss: leave() honours its hard deadline and reports it', dis && dis.urgent === false && dis.report?.hardDeadlineMs === 1500 && dis.report.elapsedMs <= 1500 && Date.now() - t0 < 2000 && session.peer === null, JSON.stringify(dis?.report));
}
{ // F2 the hard deadline overrides the handoff's 2 s floor
  const mk = async () => { const x = await makePeer(); await link(x, anchor); const am = x.peer._requireAxonaManager('env-fence'); am.axonRoles.set(1n << 201n, { cache: [], isRoot: true }); am.pubsubLeaveHandoff = () => new Promise(() => {}); return x; };
  const a = await mk(); const t0 = Date.now(); const ra = await a.peer.leave({ drain: true, notify: true, hardDeadlineMs: 300 }); const ma = Date.now() - t0;
  const b2 = await mk(); const t1 = Date.now(); const rb = await b2.peer.leave({ drain: true, notify: false, timeoutMs: 0 }); const mb = Date.now() - t1;
  check('F2 with a handoff that never ends, leave({ hardDeadlineMs: 300 }) returns in about 300 ms and reports partial-timeout',
    ra.handoff === 'partial-timeout' && ma < 600 && ra.rolesAtStart === 1, JSON.stringify({ ra, ma }));
  check('F2 control: without a hard deadline the same leave waits out the 2 s handoff floor, as 4.174.0 does',
    rb.handoff === 'partial-timeout' && mb >= 1900, JSON.stringify({ rb, mb }));
}
{ // G
  monitor.signal('visibility-visible'); await wait(300);
  const before = session.reconnects, histBefore = session.history.length;
  for (let k = 0; k < 4; k++) { monitor.signal('network-offline'); await wait(10); monitor.signal('network-online'); monitor.signal('network-online'); await wait(10); }
  await wait(800);
  const made = session.reconnects - before;
  const connects = events.filter((e) => e[0] === 'connect').length;
  check('G flapping: duplicate ready signals coalesce (at most one reconnect per ready edge)', made <= 4 && made >= 1, JSON.stringify({ made }));
  const flapCloses = session.history.slice(histBefore);
  check('G every flap that found a live generation closed it at once (urgent, no dwell), and the session ends on one live generation',
    flapCloses.length >= 1 && flapCloses.every((h) => h.urgent === true && h.reason === 'network-offline') && session.peer !== null, JSON.stringify(flapCloses.map((h) => [h.reason, h.urgent])));
  void connects;
  // Coalescing, directly: three resume() calls while disconnected make ONE connect.
  await session.suspend('fence', { urgent: true });
  const cBefore = events.filter((e) => e[0] === 'connect').length;
  const r1 = session.resume(), r2 = session.resume(), r3 = session.resume();
  const gens = await Promise.all([r1, r2, r3]);
  await wait(300);
  const cAfter = events.filter((e) => e[0] === 'connect').length;
  check('G three resume() calls while disconnected share ONE reconnect owner: one connect, one generation',
    cAfter - cBefore === 1 && gens[0] === gens[1] && gens[1] === gens[2] && session.peer !== null, JSON.stringify({ connects: cAfter - cBefore, gens }));
}
{ // H
  const m = new EnvironmentMonitor({ now: () => clock.wall, mono: () => clock.mono });
  const losses = []; m._onLoss = (e) => losses.push(e);
  m.tick();
  clock.wall += 3000; clock.mono += 3000; const stall = m.tick();
  clock.wall -= 5000; clock.mono += 1000; const back = m.tick();
  check('H a scheduling stall and a backward clock step are diagnostic only', stall === 'lag' && back === 'clock-step' && losses.length === 0 && m.serving, JSON.stringify({ stall, back, losses }));
  clock.wall += 6000; clock.mono += 1000; const sus = m.tick();
  const lost = losses.length === 1 && losses[0].urgent === true && !m.serving;
  clock.wall += 250; clock.mono += 250; const t1 = m.tick();
  clock.wall += 250; clock.mono += 250; const t2 = m.tick();
  check('H a wall jump ahead of the monotonic clock is a suspend (urgent loss); two good ticks clear it', sus === 'suspend' && lost && t1 === 'stabilizing' && t2 === 'stabilized' && m.serving, JSON.stringify({ sus, t1, t2, losses }));
}

await session.close();
try { await anchor.peer.stop(); } catch { /* */ }
clearInterval(keepAlive); clearTimeout(watchdog);
console.log(`\nfence_env_gated_disconnect: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
