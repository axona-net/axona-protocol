#!/usr/bin/env node
// =====================================================================
// fence_health_catch_up.mjs — the reader catch-up's three counters in the
// EXISTING health output (Republish r21; David 2026-12-30: "1. Yes." to
// "three read-only catch-up counters (started, completed, failed) in the
// existing health output"; asked for by Orion da87926a and Aster 9b66ab2e).
//
// A reader catch-up is silent to an application, and its one sign to an
// operator was a warn line. health().catchUp is { started, completed,
// failed } and nothing else. No new call, no callback, nothing to handle.
//
// A. the real manager counts a real catch-up and inspectCatchUp() says so
// B. health() carries it; a manager without the method gives null
// C. the block is a COPY: writing to it changes nothing in the manager
// Run: node test/fence_health_catch_up.mjs
// =====================================================================
import { splitScene, freshId, idHex } from './lib/mergeFixture.mjs';
import { AxonaPeer } from '../src/dht/AxonaPeer.js';

let passed = 0, failed = 0;
const check = (label, ok, x = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + x}`); ok ? passed++ : failed++; };
const TL = { topicLifetime: true, catchUpDelayMs: [0, 0] };
const basePeer = () => ({
  _node: { id: 'n1' }, _engine: null, _transport: null, _started: true,
  _subscriptions: new Map(), _errorHandlers: new Set(), _logHandlers: new Set(),
  _nodeIdHex: () => 'ff00aabb', _installTransportLogHook: () => {}, peers: () => [], lookaheadStats: () => null,
});
const health = (am) => AxonaPeer.prototype.health.call({ ...basePeer(), _axonaManager: am });

console.log('fence_health_catch_up: three counters in the existing health output');

// the scene of fence_reader_catch_up: R reads L, the roots merge while it is away, it returns under W
const S = await splitScene('health-catch-up', { wOpts: { ...TL }, lOpts: { ...TL } });
const topic = S.Lt.topicId;
await S.stamp(S.W, 1); await S.stamp(S.W, 3); await S.stamp(S.Ln, 2);
let rId; for (;;) { rId = await freshId(); if ((rId ^ topic) > (S.lId ^ topic) && (rId ^ topic) > (S.wId ^ topic)) break; }
const R = S.fab.addNode(rId, { ...TL });
R.am._upstream.set(topic, [idHex(S.lId)]); R.am._lastSeenTsByTopic.set(topic, 0);
R.am.pubsubSubscribe(topic); await S.fab.settle();

console.log('\nA. the manager');
check('before anything: { started: 0, completed: 0, failed: 0 } and no other key', JSON.stringify(R.am.inspectCatchUp?.()) === JSON.stringify({ started: 0, completed: 0, failed: 0 }), JSON.stringify(R.am.inspectCatchUp?.()));
R.alive = false; await S.trigger(); S.Ln.alive = false; R.alive = true; R.am._upstream.delete(topic);
await R.am._sendSubscribe(topic); await S.fab.settle();
check('a catch-up opened: started 1', R.am.inspectCatchUp?.().started === 1 && R.am.inspectCatchUp().completed === 0, JSON.stringify(R.am.inspectCatchUp?.()));
R.am._catchUpTick(S.fab.clock); await S.fab.settle();
check('it completed: { started: 1, completed: 1, failed: 0 }', JSON.stringify(R.am.inspectCatchUp?.()) === JSON.stringify({ started: 1, completed: 1, failed: 0 }), JSON.stringify(R.am.inspectCatchUp?.()));

console.log('\nB. health()');
const h = health(R.am);
check('health().catchUp is the same three numbers', JSON.stringify(h.catchUp) === JSON.stringify({ started: 1, completed: 1, failed: 0 }), JSON.stringify(h.catchUp));
check('with a manager that has no such method it is null, not zeros', health({ inspectRoles: () => [] }).catchUp === null);
check('with no manager at all it is null', health(null).catchUp === null);

console.log('\nC. a copy');
h.catchUp.started = 99;
check('writing to the block changes nothing in the manager', R.am.inspectCatchUp().started === 1 && R.am._catchUpStats.started === 1);

console.log(`\nfence_health_catch_up: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
