#!/usr/bin/env node
// =====================================================================
// fence_leave_shutdown.mjs — what leave() leaves behind, and what its hard
// deadline bounds (Environment-Gated Disconnect r5; Aster c6d6338c finding 2).
// Real AxonaPeers on a SimNetwork, armed with the maintenance interval and a
// bridge return, which is how a relay and a browser client both run.
//   [A] after leave() then stop() no timer of the peer is left: the maintenance
//       interval, the bridge-return lattice timer and the early return are
//       null, the return is stopped, and neither fires again.
//   [B] the shutdown happens BEFORE leave()'s first await, and a trial that is
//       running is told to end.
//   [C] the hard deadline bounds the WIRE work. The peer is fenced when that
//       work ends, even while a slow transport stop is still pending; leave()
//       resolves only when the transport has stopped, and reports both times.
//   [D] a transport stop that throws is reported, never thrown.
//   [E] the report carries the fields the design note names, and no other.
//   [F] the managed session reports onDisconnected only after the transport
//       has stopped, however short the hard deadline.
//   [G] CLOSURE IS CONFIRMED OR THE SESSION DOES NOT MOVE ON (Aster 2dfa509a).
//       A transport whose stop throws, still registered: closeUrgent() reports
//       it; on the orderly and the urgent path the session does not fire
//       onDisconnected and dials no replacement; it retries the close on the
//       retained handle at the next start; when the stop succeeds,
//       onDisconnected fires once and exactly one replacement connects.
//   [H] THE SAME BEFORE ADOPTION (r6; Aster 6405114c). The real connect(),
//       cancelled inside peer.ready(): it reports on its error whether what it
//       built closed; the session ends the generation at once and holds the
//       SLOT until that closure is confirmed. Throwing stop, delayed stop,
//       retry, one replacement, never two transports registered.
// =====================================================================
import { AxonaPeer }                from '../src/dht/AxonaPeer.js';
import { AxonaDomain }              from '../src/dht/AxonaDomain.js';
import { NeuronNode }               from '../src/dht/NeuronNode.js';
import { SimNetwork, simTransport } from '../src/transport/sim/index.js';
import { createNodeIdentity }       from '../src/identity/index.js';
import { createManagedSession }     from '../std/session.js';
import { connect }                  from '../src/connect.js';
import { EnvironmentMonitor }       from '../std/environment.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((res) => setTimeout(res, ms));
const keepAlive = setInterval(() => {}, 1000);                 // the peer's own timers are unref'd
const watchdog = setTimeout(() => { console.log('  ✗ WATCHDOG: the fixture did not finish within 60 s'); process.exit(1); }, 60_000);
console.log('fence_leave_shutdown: a peer that has left runs nothing, and its deadline bounds the wire');

const net = new SimNetwork(), domain = new AxonaDomain();
const ARMED = { synaptomeMaintain: { kNear: 5, intervalMs: 40, maxPerTick: 3, kCache: 8, pPending: 2, directoryMs: 1000 }, attemptGuard: {}, admissionGate: { kNear: 5, sparseFloor: 2, closeGraceMs: 60000 } };
const BR = { seeds: ['wss://first.example'], firstBridgeUrl: 'wss://first.example', periodMs: 300, sessionMs: 200, trialBindMs: 100, phaseMs: 150, keepOneIn: 0 };
async function makePeer({ stopDelayMs = 0, stopThrows = false, armed = true, failStop = false } = {}) {
  const identity = await createNodeIdentity({ lat: 40.7, lng: -74.0, extractable: false });
  const transport = simTransport({ network: net, identity, heartbeatMs: 0 });
  await transport.start(identity.id);
  const ctl = { returns: 0, maintains: 0, stopCalled: null, stopResolved: null, failStop, stopCalls: 0 };
  transport.bridgeReturn = async () => { ctl.returns++; return { url: BR.firstBridgeUrl, ms: 1, outcome: 'no-hello', bridgeId: null, sample: [], peersOffered: 0 }; };
  const realStop = transport.stop.bind(transport);
  transport.stop = async () => {
    ctl.stopCalled = Date.now(); ctl.stopCalls++;
    // failStop: the stop throws BEFORE it unregisters, so the transport is still on the network.
    if (ctl.failStop) { if (ctl.failStop === 'once') ctl.failStop = false; throw new Error('transport would not stop'); }
    if (stopDelayMs) await wait(stopDelayMs);
    if (stopThrows) { try { await realStop(); } catch { /* */ } throw new Error('socket already gone'); }
    await realStop(); ctl.stopResolved = Date.now();
  };
  const node = new NeuronNode({ id: BigInt('0x' + identity.id), lat: 40.7, lng: -74.0 });
  node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: identity, transport, ...(armed ? { ...ARMED, bridgeReturn: BR } : {}) });
  const realMaintain = peer._maintainSynaptome.bind(peer);
  peer._maintainSynaptome = async (...a) => { ctl.maintains++; return realMaintain(...a); };
  await peer.start();
  peer._requireAxonaManager?.('leave-shutdown');
  return { peer, ctl, transport };
}
const timersOf = (p) => ({ maintain: p._maintainTimer !== null, once: p._maintainOnce != null, br: p._brTimer !== null, early: p._brEarlyTimer !== null, persist: p._persistTimer != null, brStopped: p._brStopped, halted: p._halted });

console.log('\n[A] after leave() then stop(), nothing of the peer is scheduled');
{
  const { peer, ctl } = await makePeer();
  await wait(220);                                             // the interval has fired and one return has run
  const before = { ...timersOf(peer), returns: ctl.returns, maintains: ctl.maintains };
  check('A0 precondition: the armed peer IS running its interval and its bridge return (the interval fired, a return ran, both timers are live)',
    before.maintain === true && before.br === true && before.brStopped === false && before.maintains >= 2 && before.returns >= 1, JSON.stringify(before));
  await peer.leave({ hardDeadlineMs: 500 });
  await peer.stop();
  const after = timersOf(peer);
  check('A1 after leave() then stop(): the maintenance interval, its one-shot, the bridge-return timer, the early return and the persistence timer are all gone, and the return is stopped',
    after.maintain === false && after.once === false && after.br === false && after.early === false && after.persist === false && after.brStopped === true && after.halted === true, JSON.stringify(after));
  const at = { returns: ctl.returns, maintains: ctl.maintains };
  await wait(800);                                             // two and a half return periods, twenty maintenance intervals
  check('A2 in the 800 ms that follow, not one maintenance tick and not one bridge return runs',
    ctl.returns === at.returns && ctl.maintains === at.maintains, JSON.stringify({ at, now: { returns: ctl.returns, maintains: ctl.maintains } }));
}

console.log('\n[B] the shutdown comes before the first await, and ends a running trial');
{
  const { peer } = await makePeer();
  const told = [];
  peer._brTrial = { done: false, cand: null, onBound: (v) => told.push(v) };
  const leaving = peer.leave({ hardDeadlineMs: 500 });         // runs synchronously to its first await
  const atFirstAwait = { ...timersOf(peer), told: told.slice(), started: peer._started };
  check('B1 at leave()\'s first await the interval and the bridge return are already stopped and the running trial has been told false, while the peer is still started for its wire work',
    atFirstAwait.maintain === false && atFirstAwait.br === false && atFirstAwait.early === false && atFirstAwait.brStopped === true && atFirstAwait.told.length >= 1 && atFirstAwait.told[0] === false && atFirstAwait.started === true,
    JSON.stringify(atFirstAwait));
  await leaving;
}

console.log('\n[C] the hard deadline bounds the wire; closure is waited for and reported apart');
{
  const { peer, ctl } = await makePeer({ stopDelayMs: 300 });
  const t0 = Date.now(); let settled = false;
  const leaving = peer.leave({ hardDeadlineMs: 30 }).then((rep) => { settled = true; return rep; });
  await wait(120);                                             // four deadlines later, the transport stop still pending
  const mid = { started: peer._started, settled, stopCalled: ctl.stopCalled !== null, stopResolved: ctl.stopResolved !== null, ...timersOf(peer) };
  check('C1 at 120 ms of a 30 ms deadline, with the transport stop still pending: the peer is FENCED (not started, nothing scheduled), and leave() has NOT resolved',
    mid.started === false && mid.settled === false && mid.stopCalled === true && mid.stopResolved === false && mid.maintain === false && mid.br === false, JSON.stringify(mid));
  const second = await peer.leave({ hardDeadlineMs: 30 });      // while the first close is still pending
  check('C2 while the close is pending the peer answers as stopped: health() reports started false, it will not relay a signal for the transport, and a second leave() returns not-started at once without a second transport stop',
    peer.health().started === false && peer._relaySignalSink('00'.repeat(33), {}) === false && second.handoff === 'not-started' && settled === false, JSON.stringify({ started: peer.health().started, second, settled }));
  const rep = await leaving;
  const total = Date.now() - t0;
  check('C3 leave() resolves when the stop does: wireMs is inside the deadline (under 80 ms), elapsedMs covers the 300 ms stop, closed is true, and the transport had stopped before the promise resolved',
    rep.wireMs < 80 && rep.elapsedMs >= 290 && rep.closed === true && ctl.stopResolved !== null && total >= 290 && rep.hardDeadlineMs === 30, JSON.stringify({ rep, total }));
}

console.log('\n[D] a transport stop that throws');
{
  const { peer } = await makePeer({ stopThrows: true });
  let threw = false, rep = null;
  try { rep = await peer.leave({ hardDeadlineMs: 200 }); } catch { threw = true; }
  check('D1 leave() does not throw; the report says closed false and carries the error; the peer is fenced with nothing scheduled',
    threw === false && rep?.closed === false && rep?.closeError === 'socket already gone' && peer._started === false && peer._maintainTimer === null && peer._brTimer === null, JSON.stringify({ threw, rep }));
}

console.log('\n[E] the report');
{
  const { peer } = await makePeer({ armed: false });
  const rep = await peer.leave({ hardDeadlineMs: 200 });
  const keys = Object.keys(rep).sort();
  const named = ['closed', 'elapsedMs', 'handoff', 'hardDeadlineMs', 'notifySent', 'rolesAtStart', 'wireMs'];
  const optional = ['closeError', 'handoffError', 'steppedDown'];
  check('E1 leave() returns handoff, rolesAtStart, notifySent, hardDeadlineMs, wireMs, closed and elapsedMs; any other key is one of handoffError, closeError, steppedDown; there is no handoffAcked',
    named.every((k) => keys.includes(k)) && keys.every((k) => named.includes(k) || optional.includes(k)) && !('handoffAcked' in rep) && rep.wireMs <= rep.elapsedMs, JSON.stringify(rep));
  const again = await peer.leave();
  check('E2 a second leave() on the same peer is answered not-started and stops nothing twice', again.handoff === 'not-started', JSON.stringify(again));
}

console.log('\n[F] the session does not report disconnected while the close is pending');
{
  const monitor = new EnvironmentMonitor();
  let rec = null; const seen = [];
  const session = createManagedSession({
    monitor, leaveHardDeadlineMs: 30,
    connect: async () => { rec = await makePeer({ stopDelayMs: 300 }); return rec.peer; },
    onStopSubscriptions: () => {}, onStartSubscriptions: async () => {},
    onDisconnected: (e) => seen.push({ at: Date.now(), stopResolved: rec.ctl.stopResolved, closed: e.report?.closed, wireMs: e.report?.wireMs, reason: e.reason }),
  });
  await session.start();
  const t0 = Date.now();
  const suspending = session.suspend('manual', { hardDeadlineMs: 30 });
  await wait(120);
  const early = seen.length;
  await suspending;
  check('F1 with a 30 ms deadline and a 300 ms transport stop: at 120 ms onDisconnected has NOT fired; it fires once, after the stop resolved, with closed true and a wireMs inside the deadline',
    early === 0 && seen.length === 1 && seen[0].stopResolved !== null && seen[0].at >= seen[0].stopResolved && seen[0].closed === true && seen[0].wireMs < 80 && seen[0].at - t0 >= 290, JSON.stringify({ early, seen, t0 }));
  await session.close();
}

console.log('\n[G] closure is confirmed, or the session does not move on');
const reg = () => net._transports.size;
{ // the peer's own report
  const { peer, ctl } = await makePeer({ failStop: true });
  const before = reg();
  const first = await peer.closeUrgent();
  const still = reg();
  ctl.failStop = false;
  const second = await peer.closeUrgent();
  const ok = await (await makePeer()).peer.closeUrgent();
  check('G0 closeUrgent() reports closure: a transport whose stop throws is closed false with the error and is STILL registered; asked again once it can stop, closed true and unregistered; a healthy peer reports closed true and no closeError',
    first.closed === false && first.closeError === 'transport would not stop' && first.handoff === 'skipped-urgent' && still === before && second.closed === true && !('closeError' in second) && reg() === before - 1 && ok.closed === true && !('closeError' in ok),
    JSON.stringify({ first, still, before, second, after: reg(), ok }));
}
const rigSession = async ({ failStop, monitor = new EnvironmentMonitor(), stopDelayMs = 0 } = {}) => {
  const made = [], ev = [], disc = [], closeErr = [];
  const base = reg();
  const session = createManagedSession({
    monitor, leaveHardDeadlineMs: 100, backoffMinMs: 5, backoffMaxMs: 10, flapWindowMs: 0,
    connect: async ({ gen }) => { const r = await makePeer({ failStop: made.length === 0 ? failStop : false, armed: false, stopDelayMs }); made.push(r); ev.push(`connect:${gen}`); return r.peer; },
    onStopSubscriptions: () => {}, onStartSubscriptions: async () => {},
    onDisconnected: (e) => { ev.push(`disconnected:${e.sessionGen}`); disc.push(e); },
    onCloseError: (e) => { ev.push(`close-failed:${e.sessionGen}:${e.attempts}`); closeErr.push(e); },
  });
  await session.start();
  return { session, monitor, made, ev, disc, closeErr, base, regNow: () => reg() - base };
};
for (const urgent of [false, true]) {
  const name = urgent ? 'URGENT' : 'ORDERLY';
  const r = await rigSession({ failStop: true });
  await r.session.suspend('manual', { urgent, hardDeadlineMs: 50 });
  const failed = { disc: r.disc.length, closeErr: r.closeErr.length, state: r.session.state, unclosed: r.session.unclosed, registered: r.regNow(), stopCalls: r.made[0].ctl.stopCalls, report: r.closeErr[0]?.report };
  const again = await r.session.resume();
  const retried = { again, connects: r.made.length, disc: r.disc.length, closeErr: r.closeErr.length, attempts: r.closeErr[1]?.attempts, registered: r.regNow(), state: r.session.state, gen: r.session.gen };
  check(`G1 ${name}: the transport of generation 1 will not stop. onDisconnected does NOT fire; onCloseError fires once for generation 1 with closed false and the error; the state is close-failed and the peer is retained; the transport is still registered (${urgent ? 'one stop was asked' : 'the leave\'s stop and one urgent close at once: two stops asked'})`,
    failed.disc === 0 && failed.closeErr === 1 && r.closeErr[0].sessionGen === 1 && r.closeErr[0].urgent === urgent && failed.report?.closed === false && failed.report?.closeError === 'transport would not stop' && failed.state === 'close-failed'
      && failed.unclosed?.gen === 1 && failed.unclosed?.attempts === 1 && failed.registered === 1 && failed.stopCalls === (urgent ? 1 : 2), JSON.stringify(failed));
  check(`G2 ${name}: resume() while it still will not stop dials NOTHING: it resolves null, connect was called once in all, the close was tried again (onCloseError attempts 2), still no onDisconnected, one transport registered, generation 1`,
    retried.again === null && retried.connects === 1 && retried.disc === 0 && retried.closeErr === 2 && retried.attempts === 2 && retried.registered === 1 && retried.state === 'close-failed' && retried.gen === 1, JSON.stringify(retried));
  r.made[0].ctl.failStop = false;                               // the transport can stop now
  const [a, b] = await Promise.all([r.session.resume(), r.session.resume()]);   // two callers at once
  await wait(30);
  const recovered = { a, b, connects: r.made.length, disc: r.disc.map((e) => [e.sessionGen, e.report?.closed, e.report?.closeAttempts]), ev: r.ev, registered: r.regNow(), state: r.session.state, gen: r.session.gen, unclosed: r.session.unclosed, closeErr: r.closeErr.length };
  check(`G3 ${name}: once the stop succeeds, onDisconnected(1) fires ONCE with closed true (the third attempt), BEFORE connect(2); exactly ONE replacement connects under two concurrent resumes; one transport registered (the new one); generation 2 active; nothing retained`,
    a === 2 && b === 2 && recovered.connects === 2 && recovered.disc.length === 1 && recovered.disc[0].join() === '1,true,3' && r.ev.indexOf('disconnected:1') > -1 && r.ev.indexOf('disconnected:1') < r.ev.indexOf('connect:2')
      && recovered.registered === 1 && recovered.state === 'active' && recovered.gen === 2 && recovered.unclosed === null && recovered.closeErr === 2, JSON.stringify(recovered));
  await r.session.close();
}
{ // an orderly leave whose stop fails once: the urgent close at once succeeds
  const r = await rigSession({ failStop: 'once' });
  await r.session.suspend('manual', { hardDeadlineMs: 50 });
  const rep = r.disc[0]?.report;
  check('G4 an orderly leave whose transport stop throws ONCE: the urgent close that follows at once succeeds, so onDisconnected fires then, with closed true, closedBy urgent-retry and the first error kept; no onCloseError; nothing retained; nothing registered; resume connects one replacement',
    r.disc.length === 1 && rep?.closed === true && rep?.closedBy === 'urgent-retry' && rep?.firstCloseError === 'transport would not stop' && !('closeError' in rep) && r.closeErr.length === 0 && r.session.unclosed === null && r.session.state === 'disconnected' && r.regNow() === 0
      && (await r.session.resume()) === 2 && r.made.length === 2, JSON.stringify({ disc: r.disc.map((e) => e.report), closeErr: r.closeErr.length, state: r.session.state, registered: r.regNow() }));
  await r.session.close();
}
{ // the monitor's own reconnect, and close()
  const r = await rigSession({ failStop: true });
  r.monitor.signal('network-offline');                           // an urgent loss
  await wait(40);
  r.monitor.signal('network-online');                            // ready: the session's own reconnect
  await wait(60);
  const viaMonitor = { connects: r.made.length, disc: r.disc.length, closeErr: r.closeErr.length, registered: r.regNow(), state: r.session.state };
  await r.session.close();
  const closedWhileFailing = { state: r.session.state, disc: r.disc.length, closeErr: r.closeErr.length };
  r.made[0].ctl.failStop = false;
  await r.session.close();
  check('G5 a ready from the monitor while the old transport will not stop dials nothing (one connect in all, close tried again, still registered). close() on such a session ends close-failed, not closed; close() again once the transport can stop ends closed, with onDisconnected fired once and nothing registered',
    viaMonitor.connects === 1 && viaMonitor.disc === 0 && viaMonitor.closeErr === 2 && viaMonitor.registered === 1 && viaMonitor.state === 'close-failed' && closedWhileFailing.state === 'close-failed' && closedWhileFailing.disc === 0 && closedWhileFailing.closeErr === 3
      && r.session.state === 'closed' && r.disc.length === 1 && r.regNow() === 0 && r.made.length === 1, JSON.stringify({ viaMonitor, closedWhileFailing, end: { state: r.session.state, disc: r.disc.length, registered: r.regNow() } }));
}
{ // control: a transport that stops
  const r = await rigSession({ failStop: false });
  await r.session.suspend('manual', { hardDeadlineMs: 50 });
  const g = await r.session.resume();
  check('G6 control, a transport that stops: onDisconnected fires once with closed true, no onCloseError, nothing registered between generations, and resume connects generation 2',
    r.disc.length === 1 && r.disc[0].report.closed === true && r.closeErr.length === 0 && g === 2 && r.made.length === 2 && r.regNow() === 1 && r.ev.join() === 'connect:1,disconnected:1,connect:2', JSON.stringify({ ev: r.ev, registered: r.regNow() }));
  await r.session.close();
}

{ // a report that does not SAY closed is not a confirmed close
  const shapes = { 'no closed field': () => ({ handoff: 'skipped-urgent' }), 'undefined': () => undefined, 'closed: "yes"': () => ({ closed: 'yes' }), 'throws': () => { throw new Error('gone'); } };
  const out = {};
  for (const [name, make] of Object.entries(shapes)) {
    const disc = [], closeErr = [];
    const session = createManagedSession({
      monitor: new EnvironmentMonitor(), leaveHardDeadlineMs: 50, backoffMinMs: 5, flapWindowMs: 0,
      connect: async () => ({ nodeId: 'n1', leave: async () => make(), closeUrgent: async () => make() }),
      onStopSubscriptions: () => {}, onStartSubscriptions: async () => {},
      onDisconnected: (e) => disc.push(e), onCloseError: (e) => closeErr.push(e),
    });
    await session.start();
    await session.suspend('manual', { urgent: name === 'undefined' });
    out[name] = { disc: disc.length, closeErr: closeErr.length, state: session.state, closed: closeErr[0]?.report?.closed, unclosed: !!session.unclosed };
  }
  check('G7 only closed === true is a confirmed close. A peer whose report has no closed field, is undefined, says closed "yes", or whose close throws: no onDisconnected, one onCloseError with closed false, state close-failed, the peer retained',
    Object.values(out).every((o) => o.disc === 0 && o.closeErr === 1 && o.state === 'close-failed' && o.closed !== true && o.unclosed === true), JSON.stringify(out));
}
{ // two callers settle the same retained handle at once
  const r = await rigSession({ failStop: true, stopDelayMs: 60 });
  await r.session.suspend('manual', { urgent: true });
  r.made[0].ctl.failStop = false;
  const before = { disc: r.disc.length, unclosed: !!r.session.unclosed };
  await Promise.all([r.session.resume(), r.session.close()]);   // a reconnect and a close, both retrying the 60 ms stop
  await wait(30);
  check('G8 a resume and a close that retry the same slow stop at the same time: onDisconnected(1) fires ONCE, not once per caller; nothing is left registered; the closed session dials nothing',
    before.disc === 0 && before.unclosed === true && r.disc.length === 1 && r.disc[0].sessionGen === 1 && r.session.unclosed === null && r.regNow() === 0 && r.made.length === 1 && r.session.state === 'closed',
    JSON.stringify({ before, disc: r.disc.length, registered: r.regNow(), made: r.made.length, state: r.session.state }));
}

console.log('\n[H] a connect cancelled before adoption still owns what it built');
const makeWire = async ({ failStop = false, stopDelayMs = 0, hold = false, startThrows = false } = {}) => {
  const identity = await createNodeIdentity({ lat: 40.7, lng: -74.0, extractable: false });
  const transport = simTransport({ network: net, identity, heartbeatMs: 0 });
  const ctl = { failStop, stopCalls: 0, hold: null, release: null };
  if (hold) ctl.hold = new Promise((res) => { ctl.release = res; });     // the stop waits here until the test releases it, with an error or without
  if (startThrows) { const realStart = transport.start.bind(transport); transport.start = async (...a) => { await realStart(...a); const err = new Error('start failed after it registered'); throw startThrows === 'frozen' ? Object.freeze(err) : err; }; }
  const realStop = transport.stop.bind(transport);
  transport.stop = async () => { ctl.stopCalls++; if (ctl.hold) { const h = ctl.hold; ctl.hold = null; const err = await h; if (err) throw err; } if (ctl.failStop) { if (ctl.failStop === 'once') ctl.failStop = false; throw new Error('transport would not stop'); } if (stopDelayMs) await wait(stopDelayMs); await realStop(); };
  return { identity, transport, ctl };
};
const SLOW = { minPeers: 5, timeoutMs: 20_000, pollMs: 37 };   // generation 1 sits in peer.ready(): nobody to meet
const QUICK = { minPeers: 0, timeoutMs: 50 };
{ // the error connect() throws says whether what it built closed
  const bad = await makeWire({ failStop: true });
  const before = reg();
  const ac = new AbortController();
  const dial = connect({ nodeIdentity: bad.identity, transport: bad.transport, author: false, signal: ac.signal, ready: SLOW });
  await wait(120); ac.abort();
  let e1 = null; try { await dial; } catch (e) { e1 = e; }
  const stillThere = reg() - before;
  bad.ctl.failStop = false;
  const again = await e1.cleanup();
  const good = await makeWire();
  const ac2 = new AbortController();
  const dial2 = connect({ nodeIdentity: good.identity, transport: good.transport, author: false, signal: ac2.signal, ready: SLOW });
  await wait(120); ac2.abort();
  let e2 = null; try { await dial2; } catch (e) { e2 = e; }
  const lone = await makeWire({ failStop: true });
  let e3 = null; try { await connect({ nodeIdentity: lone.identity, transport: lone.transport, author: false, ready: { minPeers: 1, timeoutMs: 200, pollMs: 20 } }); } catch (e) { e3 = e; }
  lone.ctl.failStop = false; const e3again = e3?.cleanup ? await e3.cleanup() : null;
  check('H0 connect() aborted in peer.ready() with a transport that will not stop: AbortError carrying closed false, the error text and a cleanup function, the transport still registered; cleanup() once it can stop returns closed true and it is unregistered. A normal abort carries closed true and NO cleanup. A connect that fails for no mesh carries the same closure report',
    e1?.name === 'AbortError' && e1.closed === false && e1.closeError === 'transport would not stop' && typeof e1.cleanup === 'function' && stillThere === 1 && again.closed === true && reg() - before === 0
      && e2?.name === 'AbortError' && e2.closed === true && !('cleanup' in e2) && !('closeError' in e2)
      && e3?.code === 'MESH_UNREACHABLE' && e3.closed === false && typeof e3.cleanup === 'function' && e3again?.closed === true && reg() - before === 0,
    JSON.stringify({ e1: { name: e1?.name, closed: e1?.closed, closeError: e1?.closeError, cleanup: typeof e1?.cleanup }, stillThere, again, e2: { name: e2?.name, closed: e2?.closed, keys: Object.keys(e2 || {}) }, e3: { code: e3?.code, closed: e3?.closed }, e3again, reg: reg() - before }));
}
const rigDial = async (first, { cancelSettleMs = 5_000 } = {}) => {
  const wires = [], ev = [], disc = [], closeErr = [], started = [];
  const base = reg(); let maxReg = 0;
  const sampler = setInterval(() => { maxReg = Math.max(maxReg, reg() - base); }, 5);
  const session = createManagedSession({
    monitor: new EnvironmentMonitor(), backoffMinMs: 5, backoffMaxMs: 10, flapWindowMs: 0, cancelSettleMs,
    connect: async ({ gen, signal }) => {
      const w = await makeWire(wires.length === 0 ? first : {}); wires.push(w); ev.push(`connect:${gen}`);
      const res = await connect({ nodeIdentity: w.identity, transport: w.transport, author: false, signal, ...(wires.length === 1 ? { ready: SLOW } : { allowBridgeOnly: true, ready: QUICK }) });
      return res.peer;
    },
    onStopSubscriptions: () => {}, onStartSubscriptions: async (e) => { started.push(e.sessionGen); },
    onDisconnected: (e) => { ev.push(`disconnected:${e.sessionGen}`); disc.push(e); },
    onCloseError: (e) => { ev.push(`close-failed:${e.sessionGen}:${e.reason}:${e.attempts}`); closeErr.push(e); },
  });
  const first$ = session.start(); first$.catch(() => {});
  await wait(120);                                              // generation 1 is polling in peer.ready()
  return { session, wires, ev, disc, closeErr, started, first$, regNow: () => reg() - base, maxReg: () => { maxReg = Math.max(maxReg, reg() - base); return maxReg; }, end: () => clearInterval(sampler) };
};
{ // a stop that THROWS during ready
  const r = await rigDial({ failStop: true });
  const t0 = Date.now(); await r.session.suspend('manual'); const suspendMs = Date.now() - t0;
  const g1 = await r.first$; await wait(40);
  const failed = { g1, suspendMs, disc: r.disc.length, closeErr: r.closeErr.map((e) => [e.sessionGen, e.reason, e.report?.closed, e.report?.closeError]), state: r.session.state, unclosed: r.session.unclosed, registered: r.regNow(), started: r.started.length };
  check('H1 real session + real connect, generation 1 cancelled inside peer.ready(), its transport will not stop: the suspend returns at once; the session does NOT read disconnected; onCloseError fires for generation 1 (connect-cancelled, closed false); state close-failed with the cleanup retained; ONE transport still registered; nothing was adopted',
    failed.g1 === null && failed.suspendMs < 100 && failed.disc === 0 && failed.closeErr.length === 1 && failed.closeErr[0].join() === '1,connect-cancelled,false,transport would not stop' && failed.state === 'close-failed'
      && failed.unclosed?.gen === 1 && failed.registered === 1 && failed.started === 0, JSON.stringify(failed));
  const again = await r.session.resume(); await wait(20);
  const blocked = { again, connects: r.wires.length, registered: r.regNow(), max: r.maxReg(), closeErr: r.closeErr.length, attempts: r.closeErr[1]?.attempts, state: r.session.state };
  check('H2 resume while it still will not stop dials NOTHING: null, one connect in all, never two registered, the close was asked again (attempts 2)',
    blocked.again === null && blocked.connects === 1 && blocked.registered === 1 && blocked.max === 1 && blocked.closeErr === 2 && blocked.attempts === 2 && blocked.state === 'close-failed', JSON.stringify(blocked));
  r.wires[0].ctl.failStop = false;
  const [a, b] = await Promise.all([r.session.resume(), r.session.resume()]); await wait(30);
  const ok = { a, b, connects: r.wires.length, registered: r.regNow(), max: r.maxReg(), state: r.session.state, gen: r.session.gen, unclosed: r.session.unclosed, disc: r.disc.length, started: r.started, hist: r.session.history.map((h) => h.reason) };
  check('H3 once it can stop, the retry closes it and exactly ONE replacement connects under two concurrent resumes: generation 2 active, one transport registered, never two at any sample, no onDisconnected for a generation that was never adopted, history records cancelled-connect-closed',
    ok.a === 2 && ok.b === 2 && ok.connects === 2 && ok.registered === 1 && ok.max === 1 && ok.state === 'active' && ok.gen === 2 && ok.unclosed === null && ok.disc === 0 && ok.started.join() === '2' && ok.hist.includes('cancelled-connect-closed'), JSON.stringify(ok));
  r.end(); await r.session.close();
}
{ // a stop that is SLOW during ready
  const r = await rigDial({ stopDelayMs: 300 });
  const t0 = Date.now(); await r.session.suspend('manual'); const suspendMs = Date.now() - t0;
  const resumed = r.session.resume();
  await wait(150);
  const during = { suspendMs, connects: r.wires.length, registered: r.regNow(), max: r.maxReg(), state: r.session.state };
  const g = await resumed; const waitedMs = Date.now() - t0; await wait(30);
  const after = { g, waitedMs, connects: r.wires.length, registered: r.regNow(), max: r.maxReg(), closeErr: r.closeErr.length, state: r.session.state, started: r.started };
  check('H4 the same with a transport that takes 300 ms to stop: the suspend still returns at once (cancellation is prompt); a resume issued immediately has dialled NOTHING at 150 ms, with the old transport still registered; it connects generation 2 only after the stop completes (290 ms or more), and two transports are never registered together; no failure is surfaced',
    during.suspendMs < 100 && during.connects === 1 && during.registered === 1 && after.g === 2 && after.waitedMs >= 290 && after.connects === 2 && after.registered === 1 && after.max === 1 && after.closeErr === 0 && after.state === 'active' && after.started.join() === '2',
    JSON.stringify({ during, after }));
  r.end(); await r.session.close();
}
{ // control, and a peer that returns to a session which may no longer serve
  const r = await rigDial({});
  await r.session.suspend('manual'); const g = await r.session.resume(); await wait(30);
  check('H5 control, a transport that stops: cancel in ready, resume, generation 2 active, never two registered, nothing surfaced',
    g === 2 && r.wires.length === 2 && r.maxReg() === 1 && r.closeErr.length === 0 && r.session.state === 'active', JSON.stringify({ g, connects: r.wires.length, max: r.maxReg(), closeErr: r.closeErr.length, state: r.session.state }));
  r.end(); await r.session.close();
  const mon = new EnvironmentMonitor(); const closeErr = []; let rec = null, n = 0;
  const base = reg();
  const s2 = createManagedSession({
    monitor: mon, backoffMinMs: 5, flapWindowMs: 0,
    connect: async () => { n++; rec = await makePeer({ failStop: n === 1, armed: false }); if (n === 1) mon.blocking.add('offline'); return rec.peer; },   // it returns to a monitor that cannot serve
    onStopSubscriptions: () => {}, onStartSubscriptions: async () => {}, onCloseError: (e) => closeErr.push(e),
  });
  const g1 = await s2.start(); await wait(20);
  const refused = { g1, closeErr: closeErr.map((e) => [e.reason, e.report?.closed]), state: s2.state, registered: reg() - base, unclosed: !!s2.unclosed };
  const first = rec;
  mon.blocking.delete('offline'); first.ctl.failStop = false;
  const g2 = await s2.start(); await wait(20);
  check('H6 a connect that RETURNS a peer to a session whose monitor can no longer serve, and that peer will not close: not adopted, onCloseError (connect-not-adopted, closed false), close-failed, retained, still registered; once it can close, the next start closes it and connects one generation',
    refused.g1 === null && refused.closeErr.length === 1 && refused.closeErr[0].join() === 'connect-not-adopted,false' && refused.state === 'close-failed' && refused.registered === 1 && refused.unclosed === true
      && g2 === 2 && n === 2 && reg() - base === 1 && s2.state === 'active' && s2.unclosed === null, JSON.stringify({ refused, g2, n, registered: reg() - base, state: s2.state }));
  await s2.close();
}

console.log('\n[H, r7] closure UNKNOWN holds the slot; every failure after allocation is closed (Aster 647542e2)');
for (const late of ['success', 'failure']) {
  const r = await rigDial({ hold: true }, { cancelSettleMs: 150 });     // the stop outlasts the 150 ms the slot waits
  await r.session.suspend('manual');
  const g1 = await r.first$;
  const t0 = Date.now(); const blocked1 = await r.session.resume(); const waited = Date.now() - t0;
  const blocked2 = await r.session.resume(); await wait(20);
  const held = { g1, blocked1, blocked2, waited, connects: r.wires.length, registered: r.regNow(), max: r.maxReg(), state: r.session.state, unclosed: r.session.unclosed,
    errs: r.closeErr.map((e) => [e.sessionGen, e.report?.unsettled === true, e.attempts]), started: r.started.length, disc: r.disc.length };
  check(`H7 (${late}) the real connect cancelled in peer.ready(), its transport stop still pending past cancelSettleMs (150 ms): the slot waits that long, then says closure is UNKNOWN (onCloseError unsettled, close-failed) and is HELD. Two resumes dial nothing; one transport registered, never two; nothing adopted, no onDisconnected`,
    held.g1 === null && held.blocked1 === null && held.blocked2 === null && held.waited >= 130 && held.connects === 1 && held.registered === 1 && held.max === 1 && held.state === 'close-failed' && held.unclosed?.gen === 1
      && held.errs.length >= 2 && held.errs.every((e) => e[0] === 1 && e[1] === true) && held.started === 0 && held.disc === 0, JSON.stringify(held));
  if (late === 'success') {
    r.wires[0].ctl.release(null);                                 // the stop completes at last
    await wait(40);
    const [a, b] = await Promise.all([r.session.resume(), r.session.resume()]); await wait(30);
    const ok = { a, b, connects: r.wires.length, registered: r.regNow(), max: r.maxReg(), state: r.session.state, gen: r.session.gen, unclosed: r.session.unclosed, disc: r.disc.length, started: r.started };
    check('H8 LATE SUCCESS: once the held stop completes, the next resume reads the close as confirmed and exactly ONE replacement connects (two concurrent resumes): generation 2 active, one transport registered, never two at any sample, no onDisconnected for the unadopted generation',
      ok.a === 2 && ok.b === 2 && ok.connects === 2 && ok.registered === 1 && ok.max === 1 && ok.state === 'active' && ok.gen === 2 && ok.unclosed === null && ok.disc === 0 && ok.started.join() === '2', JSON.stringify(ok));
    r.end(); await r.session.close();
  } else {
    r.wires[0].ctl.failStop = true;
    r.wires[0].ctl.release(new Error('stop failed late'));        // the held stop ENDS, with an error, before it unregisters
    await wait(40);
    const still = await r.session.resume(); await wait(20);
    const lateFail = { still, connects: r.wires.length, registered: r.regNow(), max: r.maxReg(), state: r.session.state, last: r.closeErr.at(-1)?.report, unsettledNow: r.closeErr.at(-1)?.report?.unsettled === true };
    await r.session.close();
    const closedWhileHeld = { state: r.session.state, registered: r.regNow() };
    check('H9 LATE FAILURE: the held stop ends with an error. The next resume reads a close that FAILED (no longer "unsettled", the real error), still dials nothing, still one registered. close() on that session ends close-failed with the transport still registered: it does not say closed',
      lateFail.still === null && lateFail.connects === 1 && lateFail.registered === 1 && lateFail.max === 1 && lateFail.state === 'close-failed' && lateFail.unsettledNow === false && lateFail.last?.closed === false && /stop/.test(String(lateFail.last?.closeError))
        && closedWhileHeld.state === 'close-failed' && closedWhileHeld.registered === 1, JSON.stringify({ lateFail, closedWhileHeld }));
    r.wires[0].ctl.failStop = false;
    await r.session.close();
    check('H10 and the retry after it can stop: close() asks the retained cleanup again, it closes, the session ends closed with nothing registered, and still no onDisconnected was ever fired for the unadopted generation',
      r.session.state === 'closed' && r.regNow() === 0 && r.session.unclosed === null && r.disc.length === 0, JSON.stringify({ state: r.session.state, registered: r.regNow(), disc: r.disc.length }));
    r.end();
  }
}
{ // an exception AFTER allocation that is not an abort, and one BEFORE anything is allocated
  const before = reg();
  const bad = await makeWire({ startThrows: true, failStop: true });
  let e1 = null; try { await connect({ nodeIdentity: bad.identity, transport: bad.transport, author: false, ready: QUICK }); } catch (e) { e1 = e; }
  const left = reg() - before;
  bad.ctl.failStop = false;
  const again = await e1.cleanup(); const again2 = await e1.cleanup();
  const good = await makeWire({ startThrows: true });
  let e2 = null; try { await connect({ nodeIdentity: good.identity, transport: good.transport, author: false, ready: QUICK }); } catch (e) { e2 = e; }
  let e3 = null; try { await connect({ author: false }); } catch (e) { e3 = e; }                       // no location, no identity: nothing is ever built
  const pre = new AbortController(); pre.abort();
  const w4 = await makeWire();
  let e4 = null; try { await connect({ nodeIdentity: w4.identity, transport: w4.transport, author: false, signal: pre.signal }); } catch (e) { e4 = e; }
  check('H11 transport.start() registers and then throws, with NO abort: connect() rethrows the ORIGINAL error carrying allocated true, closed false, the close error and a cleanup, and the transport is still registered; cleanup() once it can stop closes it (and asked twice, stops it once). The same failure with a transport that stops carries closed true and leaves nothing registered. A failure BEFORE anything is allocated (no identity; a signal already aborted) carries allocated false, closed true and no cleanup',
    e1?.message === 'start failed after it registered' && e1.allocated === true && e1.closed === false && e1.closeError === 'transport would not stop' && typeof e1.cleanup === 'function' && left === 1 && again.closed === true && again2.closed === true && bad.ctl.stopCalls === 2
      && e2?.message === 'start failed after it registered' && e2.allocated === true && e2.closed === true && !('cleanup' in e2)
      && e3 instanceof TypeError && e3.allocated === false && e3.closed === true && !('cleanup' in e3)
      && e4?.name === 'AbortError' && e4.allocated === false && e4.closed === true && reg() - before === 0,
    JSON.stringify({ e1: { m: e1?.message, allocated: e1?.allocated, closed: e1?.closed, closeError: e1?.closeError }, left, again, stopCalls: bad.ctl.stopCalls, e2: { allocated: e2?.allocated, closed: e2?.closed }, e3: { n: e3?.name, allocated: e3?.allocated, closed: e3?.closed }, e4: { n: e4?.name, allocated: e4?.allocated }, reg: reg() - before }));
}
{ // the session, with a connect that throws after allocation and no abort
  const wires = [], closeErr = [], disc = []; const base = reg(); let maxReg = 0;
  const sampler = setInterval(() => { maxReg = Math.max(maxReg, reg() - base); }, 5);
  const session = createManagedSession({
    monitor: new EnvironmentMonitor(), backoffMinMs: 5, flapWindowMs: 0,
    connect: async ({ signal }) => {
      const w = await makeWire(wires.length === 0 ? { startThrows: true, failStop: true } : {}); wires.push(w);
      return (await connect({ nodeIdentity: w.identity, transport: w.transport, author: false, signal, allowBridgeOnly: true, ready: QUICK })).peer;
    },
    onStopSubscriptions: () => {}, onStartSubscriptions: async () => {}, onDisconnected: (e) => disc.push(e), onCloseError: (e) => closeErr.push(e),
  });
  let thrown = null; try { await session.start(); } catch (e) { thrown = e; }
  const failed = { msg: thrown?.message, state: session.state, unclosed: session.unclosed, registered: reg() - base, closeErr: closeErr.map((e) => [e.reason, e.report?.closed]) };
  const blocked = await session.start();
  wires[0].ctl.failStop = false;
  const g = await session.start(); await wait(30);
  maxReg = Math.max(maxReg, reg() - base); clearInterval(sampler);
  check('H12 in a session: start() REJECTS to its caller with the original error, and the session does not read disconnected: close-failed, cleanup retained, one transport registered. The next start dials nothing. Once it can stop, the next start closes it and connects ONE generation; never two registered',
    failed.msg === 'start failed after it registered' && failed.state === 'close-failed' && failed.unclosed?.gen === 1 && failed.registered === 1 && failed.closeErr[0]?.join() === 'connect-failed,false'
      && blocked === null && wires.length === 2 && g === 2 && session.state === 'active' && reg() - base === 1 && maxReg === 1 && disc.length === 0,
    JSON.stringify({ failed, blocked, wires: wires.length, g, state: session.state, registered: reg() - base, maxReg }));
  await session.close();
  const s3 = createManagedSession({ monitor: new EnvironmentMonitor(), backoffMinMs: 5, flapWindowMs: 0, connect: async () => (await connect({ author: false })).peer, onStopSubscriptions: () => {}, onStartSubscriptions: async () => {}, onCloseError: (e) => closeErr.push(['s3', e]) });
  let t3 = null; try { await s3.start(); } catch (e) { t3 = e; }
  check('H13 a connect that fails BEFORE allocation leaves the slot free: start() rejects with it, nothing is retained, the state is disconnected, no close failure is surfaced',
    t3 instanceof TypeError && t3.allocated === false && s3.unclosed === null && s3.state === 'disconnected' && !closeErr.some((e) => Array.isArray(e) && e[0] === 's3'), JSON.stringify({ n: t3?.name, allocated: t3?.allocated, state: s3.state }));
  await s3.close();
}

{ // r8 (Aster 4de0b849): a rejection proves the promise settled, not what was left allocated
  const before = reg();
  const bad = await makeWire({ startThrows: 'frozen', failStop: true });
  let e1 = null; try { await connect({ nodeIdentity: bad.identity, transport: bad.transport, author: false, ready: QUICK }); } catch (e) { e1 = e; }
  const left = reg() - before;
  bad.ctl.failStop = false;
  const again = await e1?.cleanup?.();
  const ok = await makeWire({ startThrows: 'frozen' });
  let e2 = null; try { await connect({ nodeIdentity: ok.identity, transport: ok.transport, author: false, ready: QUICK }); } catch (e) { e2 = e; }
  const pre = new AbortController(); pre.abort(Object.freeze(new Error('frozen reason')));
  const w3 = await makeWire();
  let e3 = null; try { await connect({ nodeIdentity: w3.identity, transport: w3.transport, author: false, signal: pre.signal }); } catch (e) { e3 = e; }
  check('H14 transport.start() registers, then throws a FROZEN error, and its stop fails: connect() throws a fresh error with the same message, the frozen original as its cause, allocated true, closed false, the close error and a cleanup; the transport is still registered until cleanup() stops it. A frozen error with a clean stop carries allocated true, closed true. A pre-aborted connect carries allocated false, closed true',
    e1 && Object.isFrozen(e1.cause) && e1.cause.message === 'start failed after it registered' && e1.message === 'start failed after it registered' && e1.allocated === true && e1.closed === false && e1.closeError === 'transport would not stop' && typeof e1.cleanup === 'function' && left === 1 && again?.closed === true
      && e2?.allocated === true && e2.closed === true && Object.isFrozen(e2.cause) && !('cleanup' in e2)
      && e3?.allocated === false && e3.closed === true && reg() - before === 0,
    JSON.stringify({ e1: { m: e1?.message, cause: !!e1?.cause, allocated: e1?.allocated, closed: e1?.closed, closeError: e1?.closeError, cleanup: typeof e1?.cleanup }, left, again, e2: { allocated: e2?.allocated, closed: e2?.closed }, e3: { n: e3?.name, allocated: e3?.allocated, closed: e3?.closed }, reg: reg() - before }));
}
{ // the same in a session: frozen error + failed stop + successful retry (Aster's reproduction)
  const wires = [], closeErr = [], disc = []; const base = reg(); let maxReg = 0;
  const sampler = setInterval(() => { maxReg = Math.max(maxReg, reg() - base); }, 5);
  const session = createManagedSession({
    monitor: new EnvironmentMonitor(), backoffMinMs: 5, flapWindowMs: 0,
    connect: async ({ signal }) => {
      const w = await makeWire(wires.length === 0 ? { startThrows: 'frozen', failStop: true } : {}); wires.push(w);
      return (await connect({ nodeIdentity: w.identity, transport: w.transport, author: false, signal, allowBridgeOnly: true, ready: QUICK })).peer;
    },
    onStopSubscriptions: () => {}, onStartSubscriptions: async () => {}, onDisconnected: (e) => disc.push(e), onCloseError: (e) => closeErr.push(e),
  });
  let thrown = null; try { await session.start(); } catch (e) { thrown = e; }
  const failedAt = { msg: thrown?.message, state: session.state, unclosed: session.unclosed?.gen, registered: reg() - base };
  const blocked = await session.start(); const blocked2 = await session.resume();
  const held = { blocked, blocked2, wires: wires.length, registered: reg() - base };
  wires[0].ctl.failStop = false;
  const g = await session.start(); await wait(30);
  maxReg = Math.max(maxReg, reg() - base); clearInterval(sampler);
  check('H15 in a session, a FROZEN start error with a failed stop (until r8: disconnected with 1 registered, the retry active with 2): close-failed, the cleanup retained, one registered; a start and a resume dial nothing. Once it can stop, the next start closes it and connects ONE replacement: never two registered',
    failedAt.msg === 'start failed after it registered' && failedAt.state === 'close-failed' && failedAt.unclosed === 1 && failedAt.registered === 1 && held.blocked === null && held.blocked2 === null && held.wires === 1 && held.registered === 1
      && g === 2 && wires.length === 2 && session.state === 'active' && reg() - base === 1 && maxReg === 1 && disc.length === 0,
    JSON.stringify({ failedAt, held, g, wires: wires.length, state: session.state, registered: reg() - base, maxReg }));
  await session.close();
  const afterClose = { state: session.state, registered: reg() - base };
  check('H15b close() on that session leaves nothing registered', afterClose.state === 'closed' && afterClose.registered === 0, JSON.stringify(afterClose));
}
{ // a foreign connector: what its rejection says decides the slot
  const run = async (reject) => {
    let calls = 0; const closeErr = [];
    const session = createManagedSession({
      monitor: new EnvironmentMonitor(), backoffMinMs: 5, flapWindowMs: 0,
      connect: async () => { calls++; throw reject(); },
      onStopSubscriptions: () => {}, onStartSubscriptions: async () => {}, onCloseError: (e) => closeErr.push(e),
    });
    let first = null; try { await session.start(); } catch (e) { first = e; }
    const state1 = session.state, unclosed1 = session.unclosed?.gen ?? null;
    let second = 'none'; try { second = await session.start(); } catch (e) { second = 'threw'; }
    const callsAfter = calls;
    await session.close();
    return { rejected: first !== null, state1, unclosed1, second, calls: callsAfter, report: closeErr[0]?.report ?? null, closedState: session.state };
  };
  const bare = await run(() => new Error('plain rejection after allocation'));
  const noHandle = await run(() => Object.assign(new Error('says it is not closed'), { closed: false }));
  const str = await run(() => 'a thrown string');
  const frozenBare = await run(() => Object.freeze(new Error('frozen and silent')));
  const heldOK = (r) => r.rejected && r.state1 === 'close-failed' && r.unclosed1 === 1 && r.second === null && r.calls === 1 && r.report?.closed === false && r.report?.unknown === true && r.closedState === 'close-failed';
  check('H16 a foreign connector that rejects WITHOUT saying what it left (a bare error, closed false with no cleanup, a thrown string, a frozen bare error): closure is UNKNOWN. onCloseError says so (closed false, unknown), the state is close-failed, the slot is HELD and the next start dials nothing; close() ends close-failed',
    heldOK(bare) && heldOK(noHandle) && heldOK(str) && heldOK(frozenBare), JSON.stringify({ bare, noHandle, str, frozenBare }));
  const clean = await run(() => Object.assign(new Error('normalized: nothing left'), { closed: true }));
  const never = await run(() => Object.assign(new Error('nothing was allocated'), { allocated: false }));
  const freeOK = (r) => r.rejected && r.state1 === 'disconnected' && r.unclosed1 === null && r.second === 'threw' && r.calls === 2 && r.report === null && r.closedState === 'closed';
  check('H17 control: a rejection that says closed true, or allocated false, frees the slot: disconnected, nothing retained, no close failure surfaced, the next start dials again, close() ends closed',
    freeOK(clean) && freeOK(never), JSON.stringify({ clean, never }));
}

clearInterval(keepAlive); clearTimeout(watchdog);
console.log(`\nfence_leave_shutdown: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
