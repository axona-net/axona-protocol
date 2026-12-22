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
// =====================================================================
import { AxonaPeer }                from '../src/dht/AxonaPeer.js';
import { AxonaDomain }              from '../src/dht/AxonaDomain.js';
import { NeuronNode }               from '../src/dht/NeuronNode.js';
import { SimNetwork, simTransport } from '../src/transport/sim/index.js';
import { createNodeIdentity }       from '../src/identity/index.js';
import { createManagedSession }     from '../std/session.js';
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
async function makePeer({ stopDelayMs = 0, stopThrows = false, armed = true } = {}) {
  const identity = await createNodeIdentity({ lat: 40.7, lng: -74.0, extractable: false });
  const transport = simTransport({ network: net, identity, heartbeatMs: 0 });
  await transport.start(identity.id);
  const ctl = { returns: 0, maintains: 0, stopCalled: null, stopResolved: null };
  transport.bridgeReturn = async () => { ctl.returns++; return { url: BR.firstBridgeUrl, ms: 1, outcome: 'no-hello', bridgeId: null, sample: [], peersOffered: 0 }; };
  const realStop = transport.stop.bind(transport);
  transport.stop = async () => {
    ctl.stopCalled = Date.now();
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

clearInterval(keepAlive); clearTimeout(watchdog);
console.log(`\nfence_leave_shutdown: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
