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
// r2 (Aster fe176420, Orion eb617ade):
//   [I][I2][I3] a loss, a monitor that cannot serve, or a suspend while
//       connect() is pending: the result is closed and never adopted; a ready
//       that arrived meanwhile gets one fresh generation.
//   [J] an orderly leave still on the wire: onDisconnected(g) precedes
//       connect(g + 1), and the old teardown does not write over the new state.
//   [K] whenSeated across a suspend is 'aborted'; a check that never answers
//       cannot defeat the timeout.
//   [L] defaultSeatedCheck: the pre-send attachment record, a non-root role and
//       a staging role are not evidence.
//   [M] the adapters clear a suspend through their own clock, and read the
//       state at attach.
//   [N] nothing local runs after closeUrgent: maintain and persistence timers,
//       cold-subscribe steer cycles, the empty-root probe, an unstarted peer.
//   [O] leave(): a thrown handoff is 'failed'; the race's losing timer is
//       cancelled; a cut-off handoff ends.
// Seventeen mutants, each red.
// Run: node test/fence_env_gated_disconnect.mjs
// =====================================================================
import {
  AxonaPeer, AxonaDomain, NeuronNode, Synapse, SimNetwork, simTransport,
  createNodeIdentity, createAuthorIdentity, clz264,
} from '../src/index.js';
import { createManagedSession } from '../std/session.js';
import { EnvironmentMonitor } from '../std/environment.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const keepAlive = setInterval(() => {}, 1000);
// A guard removed can make the fixture WAIT FOR EVER (a pull never settled, a
// seat poll that never ends). That is a failure, not a hang: the watchdog exits 1.
const watchdog = setTimeout(() => { console.log('  ✗ WATCHDOG: the fixture did not finish within 120 s'); process.exit(1); }, 120_000);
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

// ── r2 (Aster fe176420, Orion eb617ade) ─────────────────────────────────────
// Lifecycle scenes on stub peers: the session's ordering is what is under test.
const defer = () => { let resolve; const promise = new Promise((r) => { resolve = r; }); return { promise, resolve }; };
function stubSession({ leaveMs = 0, seatedCheck = undefined, flapWindowMs = 0 } = {}) {
  const mon = new EnvironmentMonitor();
  const ev = [], held = [], signals = [], peers = [];
  const sess = createManagedSession({
    monitor: mon, flapWindowMs, backoffMinMs: 5, backoffMaxMs: 10, seatPollMs: 10, leaveHardDeadlineMs: 1000, ...(seatedCheck ? { seatedCheck } : {}),
    connect: ({ gen, signal }) => {
      ev.push(['connect', gen]); signals.push(signal);
      const p = { nodeId: `n${gen}`, closed: 0, closeUrgent: async () => { p.closed++; return { handoff: 'skipped-urgent', closed: true }; }, leave: async () => { await wait(leaveMs); return { handoff: 'none', closed: true }; } };
      peers.push(p);
      const d = defer(); held.push({ gen, release: () => d.resolve(p) });
      return d.promise;
    },
    onStopSubscriptions: (e) => ev.push(['stop', e.sessionGen]),
    onStartSubscriptions: async (e) => { ev.push(['start', e.sessionGen]); },
    onDisconnected: (e) => ev.push(['disconnected', e.sessionGen]),
  });
  return { mon, sess, ev, held, signals, peers };
}
{ // I a hard loss while connect() is pending
  const { mon, sess, ev, held, signals, peers } = stubSession();
  const p1 = sess.start(); await wait(5);
  mon.signal('network-offline');                             // no peer yet: r1 fenced nothing
  const abortedAtLoss = signals[0].aborted;
  held[0].release(); const g1 = await p1; await wait(10);
  check('I a loss during a pending connect cancels that generation: connect\'s signal aborts at the loss',
    abortedAtLoss === true && sess.state !== 'connecting' || abortedAtLoss === true, JSON.stringify({ abortedAtLoss }));
  check('I the late connect result is CLOSED and never adopted: no onStartSubscriptions, not active, the session holds no peer',
    g1 === null && peers[0].closed === 1 && !ev.some((e) => e[0] === 'start') && sess.state === 'disconnected' && sess.peer === null && sess.cancelledConnects === 1,
    JSON.stringify({ g1, closed: peers[0].closed, ev, state: sess.state }));
  mon.signal('network-online'); await wait(5); held[1].release(); await wait(20);
  check('I serving again starts a NEW generation, which is adopted', sess.gen === 2 && sess.state === 'active' && ev.some((e) => e[0] === 'start' && e[1] === 2), JSON.stringify({ gen: sess.gen, state: sess.state, ev }));
  await sess.close();
}
{ // I2 the monitor says "cannot serve" when connect returns, with no loss edge for this generation to see
  const { mon, sess, ev, held, peers } = stubSession();
  const p1 = sess.start(); await wait(5);
  mon.blocking.add('offline');                               // serving is false; no callback ran
  held[0].release(); const g1 = await p1; await wait(10);
  check('I2 eligibility is asked again after connect: a result that arrives while the monitor cannot serve is closed, not adopted',
    g1 === null && peers[0].closed === 1 && !ev.some((e) => e[0] === 'start') && sess.state === 'disconnected', JSON.stringify({ g1, ev, state: sess.state }));
  await sess.close();
}
{ // I3 a manual suspend while connect() is pending, then resume BEFORE the cancelled connect returns
  const { mon, sess, ev, held, peers } = stubSession();
  const p1 = sess.start(); await wait(5);
  await sess.suspend('manual');
  const g1 = await p1;                                       // the cancelled attempt has ended; its dial has not returned
  const r = sess.resume(); await wait(40);
  const connectsWhileOldDialPending = ev.filter((e) => e[0] === 'connect').length;
  const closedBeforeArrival = peers[0]?.closed ?? 0;
  held[0].release(); await wait(20);                         // the cancelled dial returns, late
  const closedOnArrival = peers[0].closed;
  held[1].release(); const g = await r; await wait(10);
  void mon;
  // r6 (Aster 6405114c): the cancellation is prompt, the SLOT is not released by it.
  check('I3 a suspend during a pending connect cancels the attempt at once (it does not wait for the dial); a resume BEFORE the cancelled dial has returned dials NOTHING beside it',
    g1 === null && connectsWhileOldDialPending === 1 && closedBeforeArrival === 0, JSON.stringify({ g1, connectsWhileOldDialPending, closedBeforeArrival, ev }));
  check('I3 when the cancelled dial returns its peer is closed and never adopted, and only then does the resume connect ONE fresh generation',
    closedOnArrival === 1 && g === 2 && sess.state === 'active' && sess.gen === 2 && sess.peer === peers[1] && ev.filter((e) => e[0] === 'connect').length === 2 && ev.filter((e) => e[0] === 'start').length === 1 && ev.find((e) => e[0] === 'start')[1] === 2,
    JSON.stringify({ closedOnArrival, g, state: sess.state, gen: sess.gen, ev }));
  await sess.close();
}
{ // I4 (r3, Aster 9b9ca81a b) a connector that ignores cancellation for ever cannot strand re-entry
  const mon = new EnvironmentMonitor(); const ev = []; let calls = 0; const made = [];
  const sess = createManagedSession({
    monitor: mon, flapWindowMs: 0, connectTimeoutMs: 80, cancelSettleMs: 120,
    onCloseError: (e) => ev.push(['close-error', e.sessionGen, e.report?.unsettled === true]),
    connect: ({ gen }) => { calls++; ev.push(['connect', gen]); if (calls === 1) return new Promise(() => {}); const p = { nodeId: `n${gen}`, closeUrgent: async () => ({ handoff: 'skipped-urgent', closed: true }), leave: async () => ({ handoff: 'none', closed: true }) }; made.push(p); return Promise.resolve(p); },
    onStopSubscriptions: () => {}, onStartSubscriptions: async (e) => { ev.push(['start', e.sessionGen]); },
  });
  const t0 = Date.now(); const g1 = await sess.start(); const ms = Date.now() - t0;
  const t1 = Date.now(); const g2 = await sess.start(); const ms2 = Date.now() - t1; await wait(10);
  const g3 = await sess.start(); await wait(10);
  // r7 (Aster 647542e2, superseding 9b9ca81a b for an unaccounted transport): a deadline cannot prove it is gone.
  check('I4 a connect that never returns and ignores its signal is given up at connectTimeoutMs for its caller; the slot waits cancelSettleMs (120 ms), then SAYS closure is unknown (onCloseError unsettled, state close-failed) and is HELD: the next start and the one after dial NOTHING',
    g1 === null && ms >= 70 && ms < 600 && ms2 >= 100 && ms2 < 900 && g2 === null && g3 === null && calls === 1 && sess.state === 'close-failed' && sess.unclosed?.gen === 1 && sess.cancelledConnects === 1
      && sess.history.some((h) => h.reason === 'connect-timeout') && ev.filter((e) => e[0] === 'close-error' && e[1] === 1 && e[2] === true).length >= 2 && !ev.some((e) => e[0] === 'start'),
    JSON.stringify({ g1, ms, ms2, g2, g3, calls, state: sess.state, unclosed: sess.unclosed, ev, hist: sess.history.map((h) => h.reason) }));
  await sess.close();
}
{ // P (r3, Aster 9b9ca81a) start() and resume() on an ACTIVE session make no second peer
  const { sess, ev, held, peers } = stubSession();
  const p1 = sess.start(); await wait(5); held[0].release(); const g1 = await p1; await wait(10);
  const a = await sess.resume(), b2 = await sess.start(), c2 = await sess.resume(); await wait(20);
  check('P on an active stub session, resume() and start() return the live generation: one connect, one onStartSubscriptions, no stop',
    g1 === 1 && a === 1 && b2 === 1 && c2 === 1 && ev.filter((e) => e[0] === 'connect').length === 1 && ev.filter((e) => e[0] === 'start').length === 1 && !ev.some((e) => e[0] === 'stop') && peers.length === 1 && sess.peer === peers[0],
    JSON.stringify({ g1, a, b2, c2, ev }));
  await sess.close();
}
{ // J an orderly leave still on the wire when ready returns
  const { mon, sess, ev, held } = stubSession({ leaveMs: 150 });
  const p1 = sess.start(); await wait(5); held[0].release(); await p1; await wait(10);
  mon.signal('visibility-hidden');                           // orderly: leave() takes 150 ms
  mon.signal('visibility-visible');                          // ready again at once
  await wait(40);
  const connectedEarly = ev.some((e) => e[0] === 'connect' && e[1] === 2);
  await wait(200); held[1]?.release(); await wait(30);
  const iDis = ev.findIndex((e) => e[0] === 'disconnected' && e[1] === 1), iCon = ev.findIndex((e) => e[0] === 'connect' && e[1] === 2);
  check('J the next generation does not connect while the old one is still leaving: onDisconnected(1) precedes connect(2)',
    connectedEarly === false && iDis >= 0 && iCon > iDis, JSON.stringify({ connectedEarly, ev }));
  check('J the finished teardown does not write over its successor: the session ends "active" on generation 2',
    sess.gen === 2 && sess.state === 'active' && sess.peer !== null, JSON.stringify({ gen: sess.gen, state: sess.state }));
  await sess.close();
}
{ // K whenSeated across a suspend, and against a check that never answers
  const gate = defer(); let calls = 0;
  const { sess, held } = stubSession({ seatedCheck: () => { calls++; return gate.promise; } });
  const p1 = sess.start(); await wait(5); held[0].release(); const g = await p1; await wait(10);
  const w = sess.whenSeated(g, { topics: ['t'], timeoutMs: 2000 });
  await wait(10);
  await sess.suspend('manual', { urgent: true });            // aborts the signal and clears the peer; the generation NUMBER is unchanged
  gate.resolve(true);                                        // the check now answers "seated"
  const out = await w;
  check('K precondition: the check was in flight when the suspend landed, and the generation number did not change', calls === 1 && sess.gen === g, JSON.stringify({ calls, gen: sess.gen, g }));
  check('K a positive check that resolves after the generation ended is "aborted" and releases nothing', out.status === 'aborted' && out.seated.length === 0, JSON.stringify(out));
  await sess.close();
  const never = stubSession({ seatedCheck: () => new Promise(() => {}) });
  const q1 = never.sess.start(); await wait(5); never.held[0].release(); const g2 = await q1; await wait(10);
  const t0 = Date.now();
  const out2 = await never.sess.whenSeated(g2, { topics: ['t'], timeoutMs: 150 });
  check('K a seatedCheck that never answers cannot defeat the timeout: partial-timeout at about 150 ms', out2.status === 'partial-timeout' && out2.seated.length === 0 && Date.now() - t0 < 600, JSON.stringify({ out2, ms: Date.now() - t0 }));
  await never.sess.close();
}
{ // L defaultSeatedCheck: what counts as evidence
  const { defaultSeatedCheck } = await import('../std/session.js');
  const TB = 5n;
  // peer.isSeated is the KERNEL's answer (src/dht/AxonaPeer.js); std only asks it. The double borrows the real method.
  const mk = (am) => ({ _requireAxonaManager: () => ({ mySubscriptions: new Set([TB]), ...am }), _resolveReadTopic: async () => ({ topicIdBig: TB }), isSeated: AxonaPeer.prototype.isSeated });
  const placeholder = { gen: null, from: null, nonce: 'aa', seq: 1, attempts: new Map(), committed: 0 };
  const r = {
    placeholder: await defaultSeatedCheck(mk({ _topicLifetime: true, _attach: new Map([[TB, placeholder]]) }), 't'),
    committed: await defaultSeatedCheck(mk({ _topicLifetime: true, _attach: new Map([[TB, { ...placeholder, gen: { root: 'r', epoch: 1 }, from: 'p', committed: 1 }]]) }), 't'),
    backupRole: await defaultSeatedCheck(mk({ _topicLifetime: true, _attach: new Map(), axonRoles: new Map([[TB, { isRoot: false }]]) }), 't'),
    stagingRole: await defaultSeatedCheck(mk({ _topicLifetime: true, _attach: new Map(), axonRoles: new Map([[TB, { isRoot: true, staging: { corr: 'c' } }]]) }), 't'),
    rootRole: await defaultSeatedCheck(mk({ _topicLifetime: true, _attach: new Map(), axonRoles: new Map([[TB, { isRoot: true, staging: null }]]) }), 't'),
    offUpstream: await defaultSeatedCheck(mk({ _topicLifetime: false, _upstream: new Map([[TB, ['p']]]), _attach: new Map() }), 't'),
    offPlaceholderOnly: await defaultSeatedCheck(mk({ _topicLifetime: false, _upstream: new Map(), _attach: new Map([[TB, placeholder]]) }), 't'),
  };
  check('L the attachment record peer.sub() writes BEFORE it sends the SUB is not evidence; a committed attachment with a parent and a generation is',
    r.placeholder === false && r.committed === true && r.offPlaceholderOnly === false && r.offUpstream === true, JSON.stringify(r));
  check('L a non-root role and a staging role are not evidence; this node as the topic\'s root is', r.backupRole === false && r.stagingRole === false && r.rootRole === true, JSON.stringify(r));
  // On real peers, with Topic Lifetime as the kernel ships it: the SUB never leaves, so nothing can commit.
  const c = await makePeer(); await link(c, anchor);
  const am = c.peer._requireAxonaManager('env-fence');
  const absent = { region: 'useast', name: `env-fence-unreachable-${Math.floor(Math.random() * 1e9)}` };
  const tb = (await c.peer._resolveReadTopic(absent, 'env-fence')).topicIdBig;
  am._attach.set(tb, { gen: null, from: null, nonce: 'bb', seq: 1, attempts: new Map([['bb', 1]]), committed: 0 });   // exactly what _emitSubscribe leaves before the send
  am.mySubscriptions.set ? am.mySubscriptions.set(tb, { cbs: new Set() }) : am.mySubscriptions.add(tb);
  const real = await defaultSeatedCheck(c.peer, absent);
  check(`L on a real peer (topicLifetime ${am._topicLifetime ? 'armed' : 'off'}): a subscription whose SUB has not been answered is not seated`, real === false && !!am._attach.get(tb), JSON.stringify({ real }));
  await c.peer.closeUrgent();
}
{ // M the adapters: a suspend clears through the adapter's own clock, and the state at attach is read
  const { attachNode, attachBrowser } = await import('../std/environment.js');
  const m = new EnvironmentMonitor();
  const ready = []; m._onReady = (e) => ready.push(e.reason);
  const off = attachNode(m, { os: { networkInterfaces: () => ({ en0: [{ internal: false }] }) }, intervalMs: 600, fastMs: 20 });
  await wait(30);
  m.signal('os-suspend-sleep');
  await wait(900);                                           // one base tick (600 ms), then two fast ticks
  off();
  check('M attachNode: after a suspend the adapter ticks fast and the monitor stabilizes (a fixed 600 ms tick never comes within 350 ms)',
    m.serving === true && ready.includes('stabilized'), JSON.stringify({ blocking: [...m.blocking], ready }));
  const m2 = new EnvironmentMonitor();
  const off2 = attachNode(m2, { os: { networkInterfaces: () => ({ lo: [{ internal: true }] }) }, intervalMs: 5000 });
  const nodeOffline = m2.blocking.has('offline'); off2();
  const m3 = new EnvironmentMonitor();
  const el = () => ({ addEventListener() {}, removeEventListener() {} });
  const off3 = attachBrowser(m3, { ...el(), navigator: { onLine: false } }, { ...el(), visibilityState: 'hidden' }, { baseMs: 5000 });
  const browserSeeded = m3.blocking.has('hidden') && m3.blocking.has('offline'); off3();
  check('M the state at attach is read: no interface, a hidden page and navigator.onLine false each block serving from the start',
    nodeOffline === true && browserSeeded === true && m3.serving === false, JSON.stringify({ nodeOffline, blocking3: [...m3.blocking] }));
}
{ // M2 a hidden tab: leave at once by default; the APPLICATION may set a grace (David 2026-12-22: 30 s on desktop, option B)
  const EM = await import('../std/environment.js');
  const { attachBrowser } = EM;
  const fs = await import('node:fs');
  const monitorSrc = fs.readFileSync(new URL('../std/environment.js', import.meta.url), 'utf8');
  const sessionSrc = fs.readFileSync(new URL('../std/session.js', import.meta.url), 'utf8');
  const code = (src) => src.split('\n').filter((l) => !l.trim().startsWith('//') && !l.trim().startsWith('*') && !l.trim().startsWith('/*')).join('\n');
  check('M2 the invariant holds: the kernel reads NO user-agent. EnvironmentMonitor.js and session.js contain no navigator.userAgent, userAgentData or maxTouchPoints in code, and export no device judgement',
    !/userAgent|maxTouchPoints/.test(code(monitorSrc)) && !/userAgent|maxTouchPoints/.test(code(sessionSrc)) && EM.isDesktopBrowser === undefined && EM.DESKTOP_HIDDEN_GRACE_MS === undefined,
    JSON.stringify({ exports: Object.keys(EM) }));
  // The same user-agent strings as before. The kernel must treat every one of them alike.
  const UA = {
    macChrome: { userAgent: 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36', maxTouchPoints: 0, userAgentData: { mobile: false, platform: 'macOS' } },
    winFirefox: { userAgent: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:140.0) Gecko/20100101 Firefox/140.0', maxTouchPoints: 0 },
    iphone: { userAgent: 'Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Mobile/15E148 Safari/604.1', maxTouchPoints: 5 },
    androidTablet: { userAgent: 'Mozilla/5.0 (Linux; Android 15; Pixel Tablet) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36', maxTouchPoints: 5, userAgentData: { mobile: false, platform: 'Android' } },
    unknown: { userAgent: '' },
  };
  const DESK = { hiddenGraceMs: 30000 };                              // what an application that judges itself a desktop passes

  // A page double whose events can be fired, and a timer double whose clock the test owns.
  const page = (nav, vis = 'visible') => {
    const h = new Map();
    const tgt = () => ({ addEventListener(ev, fn) { (h.get(ev) || h.set(ev, []).get(ev)).push(fn); }, removeEventListener(ev, fn) { const a = h.get(ev) || []; const i = a.indexOf(fn); if (i >= 0) a.splice(i, 1); } });
    const doc = { ...tgt(), visibilityState: vis };
    const win = { ...tgt(), navigator: { onLine: true, ...nav } };
    return { doc, win, fire: (ev) => { for (const fn of [...(h.get(ev) || [])]) fn(); }, hide() { doc.visibilityState = 'hidden'; this.fire('visibilitychange'); }, show() { doc.visibilityState = 'visible'; this.fire('visibilitychange'); }, handlers: () => [...h.values()].reduce((n, a) => n + a.length, 0) };
  };
  const timers = () => { const q = new Map(); let id = 0; return { set: (fn, ms) => { q.set(++id, { fn, ms }); return id; }, clear: (i) => { q.delete(i); }, pending: () => [...q.values()].map((x) => x.ms), run: () => { const all = [...q.entries()]; q.clear(); for (const [, x] of all) x.fn(); } }; };
  const rig = (nav, opts = {}, vis = 'visible') => {
    const loss = [], ready = [];
    const m = new EnvironmentMonitor({ onLoss: (e) => loss.push(e), onReady: (e) => ready.push(e.reason) });
    const p = page(nav, vis), tm = timers();
    const off = attachBrowser(m, p.win, p.doc, { baseMs: 60_000, setTimer: tm.set, clearTimer: tm.clear, ...opts });
    return { m, p, tm, loss, ready, off };
  };

  { // the default: hidden is a leave, now, whatever the browser says it is
    const r = rig(UA.iphone); r.p.hide();
    const a = rig(UA.androidTablet); a.p.hide();
    const u = rig(UA.unknown); u.p.hide();
    const d = rig(UA.macChrome); d.p.hide();
    const f = rig(UA.winFirefox); f.p.hide();
    check('M2 with no grace set, a hidden tab leaves AT ONCE on EVERY browser, a desktop Chrome and Firefox included (the kernel does not look): one orderly loss with the 1.5 s deadline, and no timer was armed',
      [r, a, u, d, f].every((x) => x.loss.length === 1 && x.loss[0].reason === 'visibility-hidden' && x.loss[0].urgent === false && x.loss[0].hardDeadlineMs === 1500 && x.tm.pending().length === 0 && x.m.serving === false),
      JSON.stringify([r, a, u, d, f].map((x) => ({ loss: x.loss.length, timers: x.tm.pending() }))));
    r.off(); a.off(); u.off(); d.off(); f.off();
  }
  { // the application set 30 s: hidden arms it and signals nothing yet
    const r = rig(UA.macChrome, DESK); r.p.hide();
    const armed = { loss: r.loss.length, timers: r.tm.pending(), serving: r.m.serving };
    r.p.hide();                                                        // a second hidden event in the same spell
    const again = r.tm.pending().length;
    r.tm.run();
    check('M2 with the application\'s 30 s grace a hidden tab keeps serving: no loss, exactly one 30000 ms timer (a repeated hidden event arms no second one); when it fires with the tab still hidden, one orderly loss with the 1.5 s deadline',
      armed.loss === 0 && armed.serving === true && armed.timers.length === 1 && armed.timers[0] === 30000 && again === 1 && r.loss.length === 1 && r.loss[0].reason === 'visibility-hidden' && r.loss[0].urgent === false && r.loss[0].hardDeadlineMs === 1500 && r.m.serving === false,
      JSON.stringify({ armed, again, loss: r.loss }));
    r.off();
  }
  { // back inside the grace: nothing happened
    const r = rig(UA.winFirefox, DESK); r.p.hide(); r.p.show();
    const cancelled = r.tm.pending().length === 0;
    r.tm.run();
    check('M2 a tab that comes back inside the grace never leaves: the timer is cancelled, no loss, no ready (it never stopped serving), still serving',
      cancelled && r.loss.length === 0 && r.ready.length === 0 && r.m.serving === true, JSON.stringify({ cancelled, loss: r.loss, ready: r.ready }));
    // the timer double is bypassed: a stale timer that fires after the tab came back must not signal
    const s = rig(UA.macChrome, { ...DESK, clearTimer: () => {} }); s.p.hide(); s.p.show(); s.tm.run();
    check('M2 a grace timer that fires after the tab came back signals nothing (the page is read again at the deadline, the cancel is not trusted alone)',
      s.loss.length === 0 && s.m.serving === true, JSON.stringify({ loss: s.loss }));
    r.off(); s.off();
  }
  { // pagehide, freeze and offline are never delayed, and each ends the grace
    const out = {};
    for (const [ev, reason, urgent] of [['pagehide', 'pagehide', false], ['freeze', 'page-freeze', true], ['offline', 'network-offline', true]]) {
      const r = rig(UA.macChrome, DESK); r.p.hide();
      const before = r.loss.length;
      r.p.fire(ev);
      const at = { before, loss: r.loss.map((e) => `${e.reason}:${e.urgent}`), timers: r.tm.pending().length };
      r.tm.run();
      out[ev] = { ...at, after: r.loss.length, ok: before === 0 && r.loss.length === 1 && r.loss[0].reason === reason && r.loss[0].urgent === urgent && at.timers === 0 };
      r.off();
    }
    check('M2 during a grace, pagehide (orderly), freeze (urgent) and offline (urgent) each act AT ONCE and cancel the grace: one loss with that reason, no timer left, nothing more when the old deadline passes',
      out.pagehide.ok && out.freeze.ok && out.offline.ok, JSON.stringify(out));
  }
  { // explicit setting, the state at attach, and detach
    const zero = rig(UA.macChrome, { hiddenGraceMs: 0 }); zero.p.hide();
    const bad = [NaN, -1, undefined, null, '30000'].map((v) => { const q = rig(UA.macChrome, { hiddenGraceMs: v }); q.p.hide(); const o = { loss: q.loss.length, timers: q.tm.pending().length }; q.off(); return o; });
    const five = rig(UA.iphone, { hiddenGraceMs: 5000 }); five.p.hide();
    const born = rig(UA.macChrome, DESK, 'hidden');
    const det = rig(UA.macChrome, DESK); det.p.hide(); det.off(); const left = det.tm.pending().length; const handlers = det.p.handlers(); det.tm.run();
    check('M2 the grace is exactly what the application passes, on any browser (0 leaves at once; 5000 on a phone arms 5000; NaN, a negative, undefined, null and a string all mean none); a page already hidden at attach gets no grace; detach cancels a pending grace and removes every listener',
      bad.every((o) => o.loss === 1 && o.timers === 0) && zero.loss.length === 1 && zero.tm.pending().length === 0 && five.loss.length === 0 && five.tm.pending()[0] === 5000 && born.m.blocking.has('hidden') && born.tm.pending().length === 0 && left === 0 && handlers === 0 && det.loss.length === 0,
      JSON.stringify({ zero: zero.loss.length, five: five.tm.pending(), born: [...born.m.blocking], left, handlers, det: det.loss.length }));
    zero.off(); five.off(); born.off();
  }

  // ── r5 (Aster c6d6338c finding 1): the ORDERS. Each signal alone was fenced above; these are sequences. ──
  const blk = (r) => [...r.m.blocking].sort().join('+');
  { // N1 hidden in grace → offline → online
    const r = rig(UA.macChrome, DESK); r.p.hide();
    const inGrace = { serving: r.m.serving, timers: r.tm.pending().length };
    r.p.fire('offline');
    const cut = { loss: r.loss.map((e) => `${e.reason}:${e.urgent}`), blocking: blk(r), timers: r.tm.pending().length };
    r.p.fire('online');
    const online = { ready: r.ready.length, serving: r.m.serving, blocking: blk(r) };
    r.tm.run();                                                        // the old grace deadline passes
    const later = { loss: r.loss.length, ready: r.ready.length };
    r.p.show();
    const shown = { ready: r.ready.slice(), serving: r.m.serving, blocking: blk(r) };
    r.p.show(); r.p.fire('online');
    check('N1 desktop, hidden inside the 30 s grace, then offline, then online: the offline is an URGENT close at once and LATCHES hidden (blocking offline+hidden, no timer left); online alone brings NOTHING back while the document is hidden; the old deadline adds no loss; becoming visible returns ONCE, and a repeated visible or online adds none',
      inGrace.serving === true && inGrace.timers === 1 && cut.loss.join() === 'network-offline:true' && cut.blocking === 'hidden+offline' && cut.timers === 0 && online.ready === 0 && online.serving === false && online.blocking === 'hidden'
        && later.loss === 1 && later.ready === 0 && shown.ready.join() === 'visibility-visible' && shown.serving === true && shown.blocking === '' && r.ready.length === 1,
      JSON.stringify({ inGrace, cut, online, later, shown, readyEnd: r.ready }));
    r.off();
  }
  { // N2 hidden in grace → freeze → resume; and → pagehide → pageshow while still hidden
    const f = rig(UA.macChrome, DESK); f.p.hide(); f.p.fire('freeze');
    const cut = { loss: f.loss.map((e) => `${e.reason}:${e.urgent}`), blocking: blk(f) };
    f.p.fire('resume');
    const resumed = { ready: f.ready.length, blocking: blk(f) };
    f.p.show();
    const g = rig(UA.winFirefox, DESK); g.p.hide(); g.p.fire('pagehide');
    const gone = { loss: g.loss.map((e) => `${e.reason}:${e.urgent}:${e.hardDeadlineMs}`), blocking: blk(g) };
    g.p.fire('pageshow');
    const back = { ready: g.ready.length, blocking: blk(g) };
    g.p.show();
    check('N2 hidden inside the grace, then freeze, then resume: urgent close, hidden latched (frozen+hidden); resume alone returns nothing; visible returns once. The same with pagehide then pageshow: an orderly 1 s leave, pagehide\'s own block apart from the document\'s (hidden+pagehidden); pageshow with the document still hidden returns nothing; visible returns once',
      cut.loss.join() === 'page-freeze:true' && cut.blocking === 'frozen+hidden' && resumed.ready === 0 && resumed.blocking === 'hidden' && f.ready.length === 1 && f.m.serving === true
        && gone.loss.join() === 'pagehide:false:1000' && gone.blocking === 'hidden+pagehidden' && back.ready === 0 && back.blocking === 'hidden' && g.ready.length === 1 && g.m.serving === true,
      JSON.stringify({ cut, resumed, fReady: f.ready, gone, back, gReady: g.ready }));
    f.off(); g.off();
  }
  { // N3 a document hidden at attach receives pageshow (every page load fires one)
    const r = rig(UA.macChrome, DESK, 'hidden');
    const born = { blocking: blk(r), timers: r.tm.pending().length };
    r.p.fire('pageshow');
    const shownEvent = { ready: r.ready.length, serving: r.m.serving, blocking: blk(r) };
    r.p.fire('online'); r.p.fire('resume');
    const others = r.ready.length;
    r.p.show();
    check('N3 a page loaded hidden (a background tab) that receives pageshow does NOT connect: pageshow clears pagehide\'s block and nothing else; online and resume add nothing; it connects once, when the document becomes visible',
      born.blocking === 'hidden' && born.timers === 0 && shownEvent.ready === 0 && shownEvent.serving === false && shownEvent.blocking === 'hidden' && others === 0 && r.ready.length === 1 && r.ready[0] === 'visibility-visible' && r.m.serving === true,
      JSON.stringify({ born, shownEvent, others, ready: r.ready }));
    r.off();
  }
  { // N4 pagehide is its own block; a restore re-reads the document; no event is trusted to imply visibility
    const v = rig(UA.macChrome, DESK); v.p.fire('pagehide');           // an old Safari: pagehide with the document still reading visible
    const hid = { loss: v.loss.length, serving: v.m.serving, blocking: blk(v) };
    v.p.fire('pageshow');
    const b = rig(UA.macChrome, DESK); b.p.hide(); b.p.fire('pagehide');   // into the back/forward cache
    b.p.doc.visibilityState = 'visible';                               // restored: the document reads visible and NO visibilitychange is fired
    b.p.fire('pageshow');
    const restored = { ready: b.ready.slice(), blocking: blk(b), serving: b.m.serving };
    b.p.show();                                                        // if the event does come afterwards, it adds nothing
    const s = rig(UA.macChrome, DESK);
    s.p.doc.visibilityState = 'hidden';                                // the document went hidden and the event was missed
    s.p.fire('offline');
    const silent = { blocking: blk(s) };
    s.p.fire('online');
    const silentOnline = s.ready.length;
    s.p.show();
    check('N4 pagehide blocks under its own name whatever the document reads (visible: pagehidden alone, not serving, and pageshow returns once). Restored from the back/forward cache with the document visible and no visibilitychange: pageshow re-reads the document, drops the stale hidden latch and returns once; a late visibilitychange adds none. A document that went hidden with the event missed is still latched at the cut-off, because the page is read at every event',
      hid.loss === 1 && hid.serving === false && hid.blocking === 'pagehidden' && v.ready.length === 1 && v.m.serving === true
        && restored.ready.join() === 'pageshow' && restored.blocking === '' && restored.serving === true && b.ready.length === 1
        && silent.blocking === 'hidden+offline' && silentOnline === 0 && s.ready.length === 1,
      JSON.stringify({ hid, vReady: v.ready, restored, bReady: b.ready, silent, silentOnline, sReady: s.ready }));
    v.off(); b.off(); s.off();
  }
  { // N5 a tab that goes hidden while NOT serving gets no grace; and the latch does not over-block a visible node
    const r = rig(UA.macChrome, DESK); r.p.fire('offline'); r.p.hide();
    const hiddenOffline = { timers: r.tm.pending().length, blocking: blk(r), loss: r.loss.length };
    r.p.fire('online');
    const stillHidden = r.ready.length;
    r.p.show();
    const c = rig(UA.macChrome, DESK); c.p.fire('offline'); c.p.fire('online');
    check('N5 offline first, then hidden: no grace timer is armed (there is no connection for a grace to keep), hidden is latched, online returns nothing, visible returns once. Control: a VISIBLE node that goes offline and online returns once, with nothing latched',
      hiddenOffline.timers === 0 && hiddenOffline.blocking === 'hidden+offline' && hiddenOffline.loss === 1 && stillHidden === 0 && r.ready.length === 1
        && c.loss.length === 1 && c.ready.join() === 'network-online' && c.m.serving === true && blk(c) === '',
      JSON.stringify({ hiddenOffline, stillHidden, rReady: r.ready, cReady: c.ready }));
    r.off(); c.off();
  }
  // A rig whose clocks the test owns, for lateness and suspend.
  const clockRig = (opts = {}, vis = 'visible') => {
    const ck = { wall: 5_000_000, mono: 5_000_000 }; const loss = [], ready = [];
    const m = new EnvironmentMonitor({ now: () => ck.wall, mono: () => ck.mono, onLoss: (e) => loss.push(e), onReady: (e) => ready.push(e.reason) });
    const p = page(UA.macChrome, vis), tm = timers();
    const off = attachBrowser(m, p.win, p.doc, { baseMs: 60_000, setTimer: tm.set, clearTimer: tm.clear, ...opts });
    m.tick(1000);
    const step = (dMono, dWall = dMono, expected = 1000) => { ck.mono += dMono; ck.wall += dWall; return m.tick(expected); };
    return { m, p, tm, loss, ready, off, step };
  };
  { // N6 a hidden tab inside its grace is NOT judged on lateness; neither is the tick that spans the return
    const r = clockRig(DESK); r.p.hide();
    const during = []; for (let i = 0; i < 9; i++) during.push(r.step(3600));   // 32.4 s of ticks each 2.6 s late: a browser throttling a hidden tab
    const inGrace = { loss: r.loss.length, blocking: blk(r), bad: r.m._badRunMs };
    r.p.show();
    const span = r.step(6000);                                         // armed while hidden, fires after the return: 5 s late
    const afterSpan = r.m._badRunMs;
    const v1 = r.step(3600), v2 = r.step(3600), v3 = r.step(3600);     // now visible and truly late: 10.8 s
    const c = clockRig(DESK);                                          // control: the same lateness on a VISIBLE tab is stress
    const ctl = [c.step(3600), c.step(3600), c.step(3600)];
    check('N6 nine ticks each 2.6 s late over 32 s of a hidden grace raise NO runtime-stress (before: the fourth did), and no lateness is banked; the first tick after the tab returns spans hidden time and is not counted either; from then on lateness counts, and stress stands on the third visible late tick (10.8 s), exactly as on a tab that was never hidden',
      during.every((k) => k !== 'stress') && inGrace.loss === 0 && inGrace.blocking === '' && inGrace.bad === 0 && span !== 'stress' && afterSpan === 0
        && v1 !== 'stress' && v2 !== 'stress' && v3 === 'stress' && r.loss.length === 1 && r.loss[0].reason === 'runtime-stress' && ctl.join() === 'lag,lag,stress',
      JSON.stringify({ during, inGrace, span, afterSpan, v: [v1, v2, v3], loss: r.loss.map((e) => e.reason), ctl }));
    r.off(); c.off();
  }
  { // N7 an OS suspend inside the grace: the wake does not return a hidden tab
    const r = clockRig(DESK); r.p.hide();
    const slept = r.step(1000, 60_000);                                // the wall clock ran a minute ahead of the monotonic one
    const cut = { loss: r.loss.map((e) => `${e.reason}:${e.urgent}`), blocking: blk(r) };
    const t1 = r.step(250, 250, 250), t2 = r.step(250, 250, 250);
    const woke = { ticks: [t1, t2], ready: r.ready.length, blocking: blk(r) };
    r.tm.run();                                                        // the grace deadline passes: already left
    const lossAfter = r.loss.length;
    r.p.show();
    check('N7 a suspend detected inside the grace is an urgent close that latches hidden; two good ticks clear the suspend and return NOTHING while the document is hidden; the grace deadline adds no second loss; visible returns once',
      slept === 'suspend' && cut.loss.join() === 'os-suspend-sleep:true' && cut.blocking === 'hidden+suspended' && woke.ticks.join() === 'stabilizing,stabilized' && woke.ready === 0 && woke.blocking === 'hidden' && lossAfter === 1 && r.ready.length === 1 && r.m.serving === true,
      JSON.stringify({ slept, cut, woke, lossAfter, ready: r.ready }));
    r.off();
  }
  { // N8 the monitor's own rule, driven by hand: visibility is read before ANY restore decides
    const a = new EnvironmentMonitor(); const ra = []; a._onReady = (e) => ra.push(e.reason);
    a.signal('network-offline'); a.noteVisibility(true); a.signal('network-online');     // hidden after the cut-off, no hidden signal ever sent
    const b = new EnvironmentMonitor({ now: () => bw.wall, mono: () => bw.mono }); const bw = { wall: 9_000_000, mono: 9_000_000 }; const rb = []; b._onReady = (e) => rb.push(e.reason);
    b.tick(1000); bw.mono += 1000; bw.wall += 60_000; b.tick(1000);                       // suspend while visible
    b.noteVisibility(true);
    bw.mono += 250; bw.wall += 250; b.tick(250); bw.mono += 250; bw.wall += 250; const last = b.tick(250);
    const cNode = new EnvironmentMonitor(); const rc = []; cNode._onReady = (e) => rc.push(e.reason);
    cNode.signal('interfaces-none'); cNode.signal('interfaces-live');                     // a Node seat: nobody ever reports visibility
    check('N8 by hand: a node cut off while visible whose document is hidden when the condition clears does not return (an offline cleared by online; a suspend cleared by two good ticks), and each returns once on visibility-visible. A monitor nobody reports visibility to (a Node seat) is untouched: offline then online returns once',
      ra.length === 0 && a.blocking.has('hidden') && last === 'stabilized' && rb.length === 0 && b.blocking.has('hidden')
        && (a.signal('visibility-visible'), ra.length === 1) && (b.signal('visibility-visible'), rb.length === 1) && rc.join() === 'interfaces-live' && cNode.serving === true && cNode._docHidden === null,
      JSON.stringify({ ra, a: [...a.blocking], last, rb, b: [...b.blocking], rc }));
  }
  { // N9 the tick itself reads the document
    const m = new EnvironmentMonitor(); const p = page(UA.macChrome);
    const off = attachBrowser(m, p.win, p.doc, { baseMs: 20, hiddenGraceMs: 30000 });
    p.doc.visibilityState = 'hidden';                                  // no event
    await wait(90);
    check('N9 with no event at all, the adapter\'s own tick has read the document: the monitor knows it is hidden, and still serves (hidden is not a loss by itself)', m._docHidden === true && m.serving === true, JSON.stringify({ doc: m._docHidden, serving: m.serving }));
    off();
  }
}
{ // M3 runtime stress: late ticks or a full heap for 10 s is an orderly leave; 10 s of good ticks brings it back (David 2026-12-22)
  const { attachBrowser, attachNode, MONITOR_DEFAULTS: D } = await import('../std/environment.js');
  // A monitor on clocks the test owns. step(ms) advances both clocks and ticks as a 1000 ms timer would.
  const rig = (opts = {}) => {
    let wall = 1_000_000, mono = 5000; const loss = [], ready = [], diag = [];
    const m = new EnvironmentMonitor({ now: () => wall, mono: () => mono, onLoss: (e) => loss.push(e), onReady: (e) => ready.push(e.reason), onDiagnostic: (e) => diag.push(e.kind), stressLeave: true, ...opts });
    m.tick();
    return { m, loss, ready, diag, step: (ms, expected = 1000) => { wall += ms; mono += ms; return m.tick(expected); } };
  };
  check('M3 the thresholds are the ones David approved: a tick over 1000 ms late, sustained 10000 ms, recovery 10000 ms; heap at 0.9; off until an adapter or the app turns it on',
    D.stressLagMs === 1000 && D.stressSustainMs === 10000 && D.stressRecoverMs === 10000 && D.memStressRatio === 0.9 && D.stressLeave === null);
  { // sustained lag
    const r = rig();
    const seq = []; for (let i = 0; i < 4; i++) seq.push(r.step(2500));            // 1500 late each, 10000 ms in all
    const before = seq.slice(0, 3), at = seq[3];
    check('M3 ticks 1500 ms late: nothing for the first 7.5 s (each is logged as lag), and at 10 s ONE orderly loss, reason runtime-stress, deadline 1500',
      before.every((v) => v === 'lag') && at === 'stress' && r.loss.length === 1 && r.loss[0].reason === 'runtime-stress' && r.loss[0].urgent === false && r.loss[0].hardDeadlineMs === 1500 && r.m.serving === false && r.m.blocking.has('stressed'),
      JSON.stringify({ seq, loss: r.loss }));
    r.step(2500); r.step(2500);
    const still = r.loss.length;
    const rec = []; for (let i = 0; i < 10; i++) rec.push(r.step(1000));
    check('M3 more late ticks signal nothing more; then ten on-time ticks (10 s) clear it: ready once, reason runtime-stress-cleared, on the tenth tick and not before',
      still === 1 && rec.slice(0, 9).every((v) => v === 'ok') && rec[9] === 'stress-cleared' && r.ready.length === 1 && r.ready[0] === 'runtime-stress-cleared' && r.m.serving === true,
      JSON.stringify({ still, rec, ready: r.ready }));
  }
  { // not sustained, and exactly at the line
    const r = rig();
    r.step(2500); r.step(2500); r.step(2500); r.step(1000); r.step(2500); r.step(2500); r.step(2500);   // 7.5 s late, one good tick, 7.5 s late
    const edge = rig(); for (let i = 0; i < 12; i++) edge.step(2000);               // exactly 1000 late is not over the line
    const rec = rig(); for (let i = 0; i < 4; i++) rec.step(2500);                  // stressed
    for (let i = 0; i < 9; i++) rec.step(1000); rec.step(2500);                     // 9 s good, then late again
    for (let i = 0; i < 9; i++) rec.step(1000);
    check('M3 one on-time tick resets the count (7.5 s late, a good tick, 7.5 s late: no loss); a tick exactly 1000 ms late does not count; recovery interrupted by a late tick starts over',
      r.loss.length === 0 && r.m.serving === true && edge.loss.length === 0 && rec.ready.length === 0 && rec.m.blocking.has('stressed'),
      JSON.stringify({ a: r.loss.length, edge: edge.loss.length, recReady: rec.ready }));
  }
  { // a hidden page is not judged on lateness
    const r = rig(); r.m.signal('visibility-hidden'); const lossAtHide = r.loss.length;
    for (let i = 0; i < 8; i++) r.step(60_000 - 1);                                  // throttled to about one tick a minute; within the suspend drift
    const hiddenOnly = r.loss.length === lossAtHide && !r.m.blocking.has('stressed');
    r.m.signal('visibility-visible');
    check('M3 a hidden page whose timers the browser slows to one a minute is NOT stressed, and it serves the moment it is visible again (no 10 s wait)',
      hiddenOnly && r.m.serving === true && r.ready.includes('visibility-visible'), JSON.stringify({ loss: r.loss.map((e) => e.reason), blocking: [...r.m.blocking], ready: r.ready }));
    const s = rig(); for (let i = 0; i < 4; i++) s.step(2500); s.m.signal('visibility-hidden');
    for (let i = 0; i < 3; i++) s.step(30_000);                                     // late while hidden: says nothing
    const held = s.m.blocking.has('stressed');
    for (let i = 0; i < 10; i++) s.step(1000);                                      // on time while hidden: counts toward recovery
    check('M3 a node already stressed that then goes hidden: late ticks while hidden neither clear nor extend it; ten on-time ticks while hidden do clear it',
      held === true && !s.m.blocking.has('stressed') && s.m.blocking.has('hidden'), JSON.stringify({ held, blocking: [...s.m.blocking] }));
  }
  { // memory
    const r = rig(); r.m.noteMemory(0.95);
    const seq = []; for (let i = 0; i < 10; i++) seq.push(r.step(1000));
    const lossAt = r.loss.length; const detail = r.m.blocking.has('stressed');
    r.m.noteMemory(0.5); for (let i = 0; i < 10; i++) r.step(1000);
    const low = rig(); low.m.noteMemory(0.89); for (let i = 0; i < 20; i++) low.step(1000);
    const none = rig(); none.m.noteMemory(null); none.m.noteMemory(NaN); for (let i = 0; i < 20; i++) none.step(1000);
    check('M3 a heap at 0.95 of its limit with every tick ON TIME is stress after 10 s (orderly, once) and clears 10 s after the heap falls; 0.89 never is; no reading (null, NaN) never is',
      seq[9] === 'stress' && seq.slice(0, 9).every((v) => v === 'ok') && lossAt === 1 && detail && r.m.serving === true && r.ready[0] === 'runtime-stress-cleared' && low.loss.length === 0 && none.loss.length === 0,
      JSON.stringify({ seq, lossAt, ready: r.ready, low: low.loss.length, none: none.loss.length }));
  }
  { // who is on, and the suspend path is untouched
    const off = rig({ stressLeave: false }); for (let i = 0; i < 8; i++) off.step(2500);
    const el = () => ({ addEventListener() {}, removeEventListener() {} });
    const mb = new EnvironmentMonitor(); const ob = attachBrowser(mb, { ...el(), navigator: { onLine: true }, performance: { memory: { usedJSHeapSize: 95, jsHeapSizeLimit: 100 } } }, { ...el(), visibilityState: 'visible' }, { baseMs: 20 });
    await wait(90); ob();
    const mn = new EnvironmentMonitor(); const on = attachNode(mn, { os: { networkInterfaces: () => ({ en0: [{ internal: false }] }) }, intervalMs: 5000 }); on();
    const keep = new EnvironmentMonitor({ stressLeave: false }); const ok2 = attachBrowser(keep, { ...el(), navigator: { onLine: true } }, { ...el(), visibilityState: 'visible' }, { baseMs: 5000 }); ok2();
    const sus = rig(); sus.step(2500); sus.step(2500);
    const before = sus.m._badRunMs;
    let wall2; { const m = sus.m; m._now = ((f) => () => f() + 60_000)(m._now); }   // the wall clock jumps a minute ahead of the monotonic one
    const kind = sus.m.tick(1000);
    check('M3 stressLeave false: late ticks are only logged. attachBrowser turns it on and feeds the heap ratio (0.95 read from performance.memory); attachNode leaves a seat off; an explicit false survives attachBrowser. A suspend is still a suspend and resets the stress count',
      off.loss.length === 0 && off.diag.includes('event-loop-lag') && mb.cfg.stressLeave === true && mb._memRatio === 0.95 && mn.cfg.stressLeave === false && keep.cfg.stressLeave === false && before === 5000 && kind === 'suspend' && sus.m._badRunMs === 0 && sus.loss[0].reason === 'os-suspend-sleep' && sus.loss[0].urgent === true,
      JSON.stringify({ off: off.loss.length, mb: [mb.cfg.stressLeave, mb._memRatio], mn: mn.cfg.stressLeave, keep: keep.cfg.stressLeave, before, kind, loss: sus.loss }));
  }
}
{ // M4 leave() steps a child down after the handoff and before the announcement; closeUrgent() does not
  const c = await makePeer(); await link(c, anchor);
  const am = c.peer._requireAxonaManager('env-fence');
  const order = [];
  am.axonRoles.set(1n << 201n, { isRoot: false, cache: [], subscribers: new Map(), backupOf: null });   // one role, so leave() runs the handoff step
  am.pubsubLeaveHandoff = async () => { order.push('handoff'); };
  am._leaveStepDown = () => { order.push('step-down'); return { stepped: 3, rehomeSent: 5 }; };
  const tr = c.peer._transport ?? c.peer._node?.transport;
  const realNotify = tr.notify.bind(tr);
  tr.notify = (to, kind, body) => { if (kind === 'peer-leaving' && !order.includes('announce')) order.push('announce'); return realNotify(to, kind, body); };
  const report = await c.peer.leave({ drain: false, notify: true, hardDeadlineMs: 1500 });
  check('M4 a real peer\'s leave(): handoff, THEN the step-down, THEN peer-leaving; the report carries what the step-down sent',
    order.join('>') === 'handoff>step-down>announce' && report.steppedDown?.stepped === 3 && report.steppedDown?.rehomeSent === 5, JSON.stringify({ order, steppedDown: report.steppedDown }));
  const u = await makePeer(); await link(u, anchor);
  const um = u.peer._requireAxonaManager('env-fence'); let calls = 0;
  um._leaveStepDown = () => { calls++; return { stepped: 0, rehomeSent: 0 }; };
  await u.peer.closeUrgent();
  const thrower = await makePeer(); await link(thrower, anchor);
  thrower.peer._requireAxonaManager('env-fence')._leaveStepDown = () => { throw new Error('boom'); };
  const r2 = await thrower.peer.leave({ drain: false, notify: false, hardDeadlineMs: 500 });
  check('M4 closeUrgent() never steps down (it has no wire to speak on); a step-down that throws does not stop leave()',
    calls === 0 && thrower.peer._started === false && r2.steppedDown === undefined, JSON.stringify({ calls, started: thrower.peer._started, r2 }));
}
{ // M5 a return the monitor starts whose connect() throws: reported, never an unhandled rejection
  const unhandled = []; const onUnhandled = (e) => unhandled.push(String(e?.message || e));
  process.on('unhandledRejection', onUnhandled);
  const m = new EnvironmentMonitor();
  const errs = []; let calls = 0;
  const sess = createManagedSession({
    monitor: m,
    connect: async () => { calls++; throw Object.assign(new Error('connect: no live WebRTC peers'), { code: 'MESH_UNREACHABLE', allocated: true, closed: true }); },   // what the real connect() says on its no-mesh throw: built, and closed (r8: a bare rejection holds the slot)
    onStartSubscriptions: async () => {}, onStopSubscriptions: () => {},
    onConnectError: (err, e) => errs.push({ code: err.code, reason: e.reason }),
  });
  m.signal('network-offline');
  m.signal('network-online');                                          // the monitor starts the reconnect; nobody awaits it
  await wait(60);
  const hist = sess.history.filter((h) => h.reason === 'connect-failed');
  let direct = null; try { await sess.start(); } catch (e) { direct = e.code; }
  await wait(30);
  process.off('unhandledRejection', onUnhandled);
  check('M5 the monitor says ready and connect() throws: no unhandled rejection, onConnectError gets the error and the reason, the history records it, and the session holds no peer',
    unhandled.length === 0 && calls >= 1 && errs.length === 1 && errs[0].code === 'MESH_UNREACHABLE' && errs[0].reason === 'network-online' && hist.length === 1 && hist[0].report.error.includes('no live WebRTC') && sess.peer === null,
    JSON.stringify({ unhandled, calls, errs, hist: hist.length, peer: !!sess.peer }));
  check('M5 start() called by the app still REJECTS to its caller with the same error (the app awaited it; onConnectError is not called for it)',
    direct === 'MESH_UNREACHABLE' && errs.length === 1, JSON.stringify({ direct, errs: errs.length }));
  await sess.close();
}
{ // M6 the std rule: the monitor, the session and the desktop check use ONLY the public peer API
  const fs = await import('node:fs');
  const read = (f) => fs.readFileSync(new URL(`../std/${f}`, import.meta.url), 'utf8');
  const code = (src) => src.split('\n').filter((l) => { const s = l.trim(); return !(s.startsWith('//') || s.startsWith('*') || s.startsWith('/*')); }).join('\n');
  const files = ['environment.js', 'session.js', 'desktop.js'];
  const found = {};
  for (const f of files) {
    const c = code(read(f));
    found[f] = {
      importsKernel: /from\s+['"]\.\.\/src\//.test(c) || /import\(['"]\.\.\/src\//.test(c),
      imports: (c.match(/^\s*import\s/mg) || []).length,
      peerInternals: (c.match(/\b(?:peer|late|p)\??\._[A-Za-z]/g) || []),
      managerReach: /_axonaManager|_requireAxonaManager|_resolveReadTopic|_nodeIdHex|_transport\b|_node\b/.test(c),
    };
  }
  check('M6 std/environment.js, std/session.js and std/desktop.js import nothing from the kernel, and no line of code reads an underscore member of a peer or names a manager internal',
    files.every((f) => !found[f].importsKernel && found[f].imports === 0 && found[f].peerInternals.length === 0 && !found[f].managerReach), JSON.stringify(found));
  const std = await import('../std/index.js');
  const pkg = JSON.parse(fs.readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
  check('M6 one import path: everything is exported from @axona/protocol/std, and the two paths that never shipped (./session.js, ./runtime/*.js) are gone from the package',
    ['EnvironmentMonitor', 'attachBrowser', 'attachNode', 'tickLoop', 'createManagedSession', 'defaultSeatedCheck', 'isDesktopBrowser', 'hiddenGraceMs', 'DESKTOP_HIDDEN_GRACE_MS', 'chunkBytes'].every((k) => k in std)
    && !('./session.js' in pkg.exports) && !('./runtime/*.js' in pkg.exports) && pkg.exports['./std'] === './std/index.js' && !fs.existsSync(new URL('../src/session.js', import.meta.url)) && !fs.existsSync(new URL('../src/runtime', import.meta.url)),
    JSON.stringify({ missing: ['EnvironmentMonitor', 'attachBrowser', 'createManagedSession', 'isDesktopBrowser', 'hiddenGraceMs'].filter((k) => !(k in std)), exports: Object.keys(pkg.exports).filter((k) => /session|runtime|std/.test(k)) }));
  // The desktop judgement: the application's, in std.
  const UA = {
    macChrome: { userAgent: 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36', maxTouchPoints: 0, userAgentData: { mobile: false, platform: 'macOS' } },
    winFirefox: { userAgent: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:140.0) Gecko/20100101 Firefox/140.0', maxTouchPoints: 0 },
    linuxChrome: { userAgent: 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36', maxTouchPoints: 0 },
    iphone: { userAgent: 'Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Mobile/15E148 Safari/604.1', maxTouchPoints: 5 },
    ipadDesktopUA: { userAgent: 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Safari/605.1.15', maxTouchPoints: 5 },
    androidPhone: { userAgent: 'Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Mobile Safari/537.36', maxTouchPoints: 5, userAgentData: { mobile: true, platform: 'Android' } },
    androidTablet: { userAgent: 'Mozilla/5.0 (Linux; Android 15; Pixel Tablet) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36', maxTouchPoints: 5, userAgentData: { mobile: false, platform: 'Android' } },
    unknown: { userAgent: '' },
  };
  const g = Object.fromEntries(Object.entries(UA).map(([k, nav]) => [k, std.hiddenGraceMs({ navigator: nav })]));
  check('M6 std.hiddenGraceMs: 30000 for Mac Chrome, Windows Firefox and Linux Chrome; 0 for an iPhone, an iPad sending a Mac user-agent, an Android phone, an Android tablet, an empty user-agent and no navigator at all',
    std.DESKTOP_HIDDEN_GRACE_MS === 30000 && g.macChrome === 30000 && g.winFirefox === 30000 && g.linuxChrome === 30000 && g.iphone === 0 && g.ipadDesktopUA === 0 && g.androidPhone === 0 && g.androidTablet === 0 && g.unknown === 0 && std.hiddenGraceMs({}) === 0 && std.hiddenGraceMs(undefined) === 0, JSON.stringify(g));
  // The three public members the session now uses in place of internals.
  const c = await makePeer(); await link(c, anchor);
  const absent = { region: 'useast', name: `env-fence-public-${Math.floor(Math.random() * 1e9)}` };
  const idOk = typeof c.peer.nodeId === 'string' && c.peer.nodeId.toLowerCase() === c.hex.toLowerCase();
  const notSeated = await c.peer.isSeated(absent);
  await c.peer.pub(absent, { v: 1 }, { signWith: author });
  await c.peer.sub(absent, () => {}, { since: 'latest' });
  const seatedRoot = await c.peer.isSeated(absent);                     // alone on the topic: this node is its root
  let nodeStops = 0; const realStop = c.node.transport.stop.bind(c.node.transport);
  c.node.transport.stop = async (...a) => { nodeStops++; return realStop(...a); };
  c.peer._transport = null;                                             // a host that wired its transport onto node.transport only
  await c.peer.leave({ drain: false, notify: false, hardDeadlineMs: 500 });
  check('M6 the public members the session uses: peer.nodeId is this node\'s hex id; peer.isSeated() is false for a topic never subscribed and true once this node roots and subscribes it; leave() stops a transport that was wired onto node.transport only',
    idOk && notSeated === false && seatedRoot === true && nodeStops === 1 && c.peer._started === false, JSON.stringify({ idOk, notSeated, seatedRoot, nodeStops, started: c.peer._started }));
}
{ // N nothing local keeps running after closeUrgent
  const c = await makePeer(); await link(c, anchor);
  const am = c.peer._requireAxonaManager('env-fence');
  c.peer._maintainCfg = c.peer._maintainCfg || {};
  c.peer._maintainPending = false; c.peer._scheduleMaintain();
  let flushes = 0;
  c.peer._persist = c.peer._persist || {}; c.peer._persistDirty = c.peer._persistDirty || new Set(); c.peer._persistFlushMs = 5000;
  c.peer._flushDirtyToPersist = async () => { flushes++; };
  c.peer._markPersistDirty('synaptome');
  const absent = { region: 'useast', name: `env-fence-cold-${Math.floor(Math.random() * 1e9)}` };
  await c.peer.sub(absent, () => {}, { since: 'latest' });
  if (!am._coldSteerGen) am._coldSteerGen = new Map();
  if (!am._coldSteerGen.size) am._coldSteerGen.set(1n << 202n, 1);
  const armed = { maintain: !!c.peer._maintainOnce, persist: !!c.peer._persistTimer, steer: am._coldSteerGen.size };
  let subsAfter = 0, lookupsAfter = 0;
  await c.peer.closeUrgent();
  const atClose = { maintain: c.peer._maintainOnce ?? null, persist: c.peer._persistTimer ?? null };   // read at once: both timers would clear themselves by firing
  const emit = am._emitSubscribe.bind(am); am._emitSubscribe = (...x) => { subsAfter++; return emit(...x); };
  if (am.dht?.lookup) { const lk = am.dht.lookup.bind(am.dht); am.dht.lookup = (...x) => { lookupsAfter++; if (process.env.FENCE_TRACE) console.log(new Error('lookup-after-close').stack); return lk(...x); }; }
  await wait(1800);                                          // past SUB_RETRY_MS (1500)
  // the empty-root probe, driven directly on an empty root this fence makes, so the check does not depend on which random id is closer to a topic
  const tbE = (await c.peer._resolveReadTopic({ region: 'useast', name: `env-fence-empty-${Math.floor(Math.random() * 1e9)}` }, 'env-fence')).topicIdBig;
  const roleE = am._rootClaim.become(tbE, 'sub-terminal');
  let tableReads = 0; const fk = am.dht.findKClosest?.bind(am.dht); if (fk) am.dht.findKClosest = (...x) => { tableReads++; return fk(...x); };
  const before = { lookups: lookupsAfter, tableReads, burst: am._burstTimers.size };
  await am._emptyRootProbe(tbE); am._scheduleEmptyRootProbe(tbE);
  check('N an empty-root probe asked of the stopped manager reads no table, runs no lookup and arms no timer',
    roleE?.isRoot === true && roleE.cache.length === 0 && lookupsAfter === before.lookups && tableReads === before.tableReads && am._burstTimers.size === before.burst, JSON.stringify({ before, lookupsAfter, tableReads, burst: am._burstTimers.size }));
  check('N precondition: a maintain timer, a persistence timer and a cold-subscribe steer cycle were all armed at the close', armed.maintain && armed.persist && armed.steer >= 1, JSON.stringify(armed));
  check('N closeUrgent clears the maintain and persistence timers (what the persistence timer would have written is flushed once), ends the steer cycles and marks the manager stopped',
    atClose.maintain === null && atClose.persist === null && flushes >= 1 && am._coldSteerGen.size === 0 && am._stopped === true, JSON.stringify({ m: !!atClose.maintain, p: !!atClose.persist, flushes, steer: am._coldSteerGen.size, stopped: am._stopped }));
  check('N 1.8 s later (past the 1.5 s steer retry) the closed peer has run no lookup and sent no SUB', subsAfter === 0 && lookupsAfter === 0, JSON.stringify({ subsAfter, lookupsAfter }));
  // a peer whose start() never finished: stop() returns early, the manager is retired all the same
  const d = await makePeer(); const amD = d.peer._requireAxonaManager('env-fence');
  d.peer._started = false; amD.start?.();
  const tickArmed = !!amD._timer;
  await d.peer.closeUrgent();
  check('N closeUrgent on a peer that never finished start() still stops the manager\'s tick', tickArmed && amD._timer == null && amD._stopped === true, JSON.stringify({ tickArmed, timer: !!amD._timer, stopped: amD._stopped }));
}
{ // O leave(): a failed handoff says so; the race's losing timer is cancelled; a cut-off handoff ends
  const mk = async (handoff) => { const x = await makePeer(); await link(x, anchor); const am = x.peer._requireAxonaManager('env-fence'); am.axonRoles.set(1n << 203n, { cache: [], isRoot: true }); if (handoff) am.pubsubLeaveHandoff = handoff; return { x, am }; };
  const a = await mk(() => Promise.reject(new Error('boom')));
  const ra = await a.x.peer.leave({ drain: false, notify: false, timeoutMs: 0 });
  check('O a handoff that throws is reported "failed" with its error, never "completed"', ra.handoff === 'failed' && /boom/.test(ra.handoffError || ''), JSON.stringify(ra));
  // the losing timer: the handoff finishes at once, and the 2.1 s bound must not stay armed
  const b = await mk(() => Promise.resolve());
  const realSet = globalThis.setTimeout, realClear = globalThis.clearTimeout; const live = new Set();
  globalThis.setTimeout = (fn, ms, ...r) => { const t = realSet(() => { live.delete(t); fn(...r); }, ms); if (ms >= 2000) live.add(t); return t; };
  globalThis.clearTimeout = (t) => { live.delete(t); return realClear(t); };
  let rb; try { rb = await b.x.peer.leave({ drain: false, notify: false, timeoutMs: 0 }); } finally { globalThis.setTimeout = realSet; globalThis.clearTimeout = realClear; }
  const left = live.size; for (const t of live) realClear(t);
  check('O when the handoff wins the race, the 2.1 s bound it raced is cancelled: no long timer is left armed', rb.handoff === 'completed' && left === 0, JSON.stringify({ rb, left }));
  // the real handoff, told to end. The role is made here, so the scene does
  // not depend on which of two random ids is closer to the topic.
  const c = await makePeer(); await link(c, anchor);
  const amC = c.peer._requireAxonaManager('env-fence');
  const Tc = { region: 'useast', name: `env-fence-handoff-${Math.floor(Math.random() * 1e9)}` };
  const tbC = (await c.peer._resolveReadTopic(Tc, 'env-fence')).topicIdBig;
  const roleC = amC._rootClaim.become(tbC, 'sub-terminal');
  amC._cachePush(roleC, { msgId: 'e'.repeat(64), publishTs: Date.now(), json: '{"k":1}', seq: 1 });
  const run = async (abortAfterMs) => {
    let pushes = 0;
    amC.dht.findKClosest = async () => { await wait(60); return [anchor.hex]; };   // an heir exists, found after 60 ms
    amC.dht.lookup = async () => { await wait(60); return { path: [anchor.hex] }; };
    amC._syncPush = () => { pushes++; return Promise.resolve(); };
    const t0 = Date.now();
    const hp = amC.pubsubLeaveHandoff();
    if (abortAfterMs !== null) { await wait(abortAfterMs); amC._leaveHandoffAbort = true; }
    await hp;
    return { pushes, ms: Date.now() - t0 };
  };
  const control = await run(null), cutRun = await run(10);
  check('O precondition: left alone, the real handoff resolves the heir and pushes to it', roleC.isRoot === true && roleC.cache.length === 1 && control.pushes >= 1, JSON.stringify({ control }));
  check('O the same handoff, cut off while resolving its heir, ENDS: no push is sent and it returns well inside the retry rounds it would have run',
    cutRun.pushes === 0 && cutRun.ms < control.ms, JSON.stringify({ control, cutRun }));
  const hard = await mk(() => new Promise(() => {}));
  let flagAtStop = null; const st = hard.am.stop.bind(hard.am); hard.am.stop = () => { if (flagAtStop === null) flagAtStop = hard.am._leaveHandoffAbort === true; return st(); };
  hard.am._leaveHandoffAbort = false;
  await hard.x.peer.leave({ drain: false, notify: false, hardDeadlineMs: 100 });
  check('O leave({ hardDeadlineMs }) tells a handoff it cut off to end AT the cut-off, before the manager stops', flagAtStop === true, String(flagAtStop));
  await c.peer.closeUrgent();
}

{ // P2 (r3) the same on REAL peers over the sim network: the first peer's manager, transport and subscription are all still its own
  if (!session.peer) { await session.resume(); await wait(300); }
  await session.whenRegistered(session.gen);
  const g = session.gen, peer1 = session.peer, am1 = peer1._requireAxonaManager('env-fence');
  const tb = (await peer1._resolveReadTopic(T, 'env-fence')).topicIdBig;
  const before = { connects: events.filter((e) => e[0] === 'connect').length, starts: events.filter((e) => e[0] === 'start').length, stops: events.filter((e) => e[0] === 'stop').length, ids: ids.length, hist: session.history.length };
  const r1 = await session.resume(), r2 = await session.start(); await wait(300);
  const after = { connects: events.filter((e) => e[0] === 'connect').length, starts: events.filter((e) => e[0] === 'start').length, stops: events.filter((e) => e[0] === 'stop').length, ids: ids.length, hist: session.history.length };
  check('P2 precondition: the real session is active on one generation with its subscription registered', session.state === 'active' && am1.mySubscriptions.has(tb) && peer1._started === true, JSON.stringify({ state: session.state, g }));
  check('P2 resume() then start() on the active real session: the same generation, no new connect, no new node id, no stop, no close',
    r1 === g && r2 === g && session.gen === g && after.connects === before.connects && after.starts === before.starts && after.stops === before.stops && after.ids === before.ids && after.hist === before.hist, JSON.stringify({ r1, r2, g, before, after }));
  check('P2 the first peer is accounted for: it is still the session\'s peer, started, its manager ticking and holding the subscription, its transport not stopped',
    session.peer === peer1 && peer1._started === true && am1._stopped !== true && !!am1._timer && am1.mySubscriptions.has(tb) && session.state === 'active', JSON.stringify({ same: session.peer === peer1, started: peer1._started, stopped: am1._stopped, timer: !!am1._timer }));
}

await session.close();
try { await anchor.peer.stop(); } catch { /* */ }
clearInterval(keepAlive); clearTimeout(watchdog);
console.log(`\nfence_env_gated_disconnect: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
