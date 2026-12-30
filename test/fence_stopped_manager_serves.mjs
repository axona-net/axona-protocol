#!/usr/bin/env node
// =====================================================================
// fence_stopped_manager_serves.mjs — a STOPPED manager serves nothing
// (council 38ca83aa, 56a05677; Orion caefd7bb: "a stopped manager should not
// act as a zombie root that seats readers without maintaining/replicating").
//
// stop() set _stopped and cleared the timers. The routed handlers stayed
// registered and none read the flag. So after a bare stop(), with the
// transport still up, a node went on seating subscribers and stamping
// publishes: a root that serves and no longer renews, verifies or
// replicates. Found through smoke_interloper_convergence c2, where the
// "dead" joiner seated the late subscriber in every run.
//
// leave() and closeUrgent() stop the transport, so they were never exposed.
// This is the bare stop().
//
// Run: node test/fence_stopped_manager_serves.mjs
// =====================================================================
import { splitScene, freshId, idHex, author } from './lib/mergeFixture.mjs';
import { buildEnvelope } from '../src/pubsub/envelope.js';

let passed = 0, failed = 0;
const check = (label, ok, x = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + x}`); ok ? passed++ : failed++; };
console.log('fence_stopped_manager_serves: a stopped manager serves nothing');

const S = await splitScene('stopped-manager-serves');
const topic = S.Lt.topicId, tHex = idHex(topic);
const W = S.W, w = S.wRole;
await S.stamp(W, 1);
const farId = async () => { for (;;) { const id = await freshId(); if ((id ^ topic) > (S.lId ^ topic) && (id ^ topic) > (S.wId ^ topic)) return id; } };
const subPayload = (id) => ({ topicId: tHex, subscriberId: idHex(id), since: 0 });
const pubPayload = async (k) => { S.fab.clock += 10; const env = await buildEnvelope({ topic: S.Lt.desc, message: { k }, seq: k, identity: author, ts: S.fab.clock }); return { env, payload: { topicId: tHex, json: JSON.stringify(env) } }; };

console.log('\n— running');
const a = await farId();
const r1 = await W.handlers.get('pubsub:sub')(subPayload(a), S.meta(W)); await S.fab.settle();
check('(control) a running root seats a subscriber and consumes the frame', w.subscribers.has(idHex(a)) && r1 === 'consumed', String(r1));

console.log('\n— stopped');
W.am.stop();
check('(setup) the manager is stopped; it still holds its role and reads isRoot', W.am._stopped === true && w.isRoot === true && W.am.axonRoles.has(topic));
const b = await farId();
const r2 = await W.handlers.get('pubsub:sub')(subPayload(b), S.meta(W)); await S.fab.settle();
check('a SUB is NOT seated, and the frame is not consumed', !w.subscribers.has(idHex(b)) && r2 !== 'consumed', JSON.stringify({ seated: w.subscribers.has(idHex(b)), r: r2 }));
const n0 = w.cache.length;
const p = await pubPayload(2);
const r3 = await W.handlers.get('pubsub:pub')(p.payload, S.meta(W)); await S.fab.settle();
check('a PUB is NOT stamped, and the frame is not consumed', w.cache.length === n0 && !w.cacheIds.has(p.env.msgId) && r3 !== 'consumed', JSON.stringify({ cache: w.cache.length, r: r3 }));
const sent0 = (S.fab.sent || []).length;
const r4 = await W.handlers.get('pubsub:unsub')({ topicId: tHex, subscriberId: idHex(a) }, S.meta(W)); await S.fab.settle();
check('an UNSUB changes nothing either: every routed handler is covered, not two', w.subscribers.has(idHex(a)) && r4 !== 'consumed', String(r4));
check('and the stopped manager sent nothing in answer', (S.fab.sent || []).length === sent0, String((S.fab.sent || []).length - sent0));

console.log('\n— started again');
W.am.start();
const r5 = await W.handlers.get('pubsub:sub')(subPayload(b), S.meta(W)); await S.fab.settle();
check('start() serves again: the same SUB is seated', w.subscribers.has(idHex(b)) && r5 === 'consumed', String(r5));
W.am.stop();

console.log(`\nfence_stopped_manager_serves: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
