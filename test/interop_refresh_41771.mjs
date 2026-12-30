#!/usr/bin/env node
// =====================================================================
// interop_refresh_41771.mjs — the refresh request against the REAL 4.177.1
// kernel (note v0.7, "Nodes on 4.177.1"; Aster 6bc38555 and 6adcda99: "Keep
// the mixed-copy scene as a regression"). Not in the test manifest: it
// extracts the v4.177.1 tag with `git archive` into a temp directory and
// imports AxonaManager from there, as interop_admission_4174.mjs does.
//
// W is this branch with the switch ON. L is a 4.177.1 manager and, after the
// merge, W's child. A 4.177.1 holder caches four fields. Three scenes:
//   live first arrival   it caches no request; its live fan-out passes the
//                        ORIGINAL entry down, request included
//   held duplicate       a refresh of an id it holds stops there
//   replay               what it sends later is rebuilt from four fields
// and the updated holder beside it keeps what it took.
// In-memory managers on one fabric. It is NOT fleet evidence.
// Run: node test/interop_refresh_41771.mjs
// =====================================================================
import { execFileSync } from 'node:child_process';
import { mkdtempSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { splitScene, idHex, author } from './lib/mergeFixture.mjs';
import { buildEnvelope } from '../src/pubsub/envelope.js';
import { buildRefresh } from '../src/pubsub/refresh.js';
import { AxonaManager as New } from '../src/pubsub/AxonaManager.js';

const here = dirname(fileURLToPath(import.meta.url));
const repo = join(here, '..');
const dir = mkdtempSync(join(tmpdir(), 'axona-41771-'));
execFileSync('bash', ['-c', `git -C "${repo}" archive v4.177.1 src test/lib package.json | tar -x -C "${dir}"`]);
symlinkSync(join(repo, 'node_modules'), join(dir, 'node_modules'));
const { AxonaManager: Old } = await import(pathToFileURL(join(dir, 'src/pubsub/AxonaManager.js')).href);
const { sealTestDht: oldSeal } = await import(pathToFileURL(join(dir, 'test/lib/testCapability.mjs')).href);
const { KERNEL_VERSION: oldVer } = await import(pathToFileURL(join(dir, 'src/transport/handshake.js')).href);

let passed = 0, failed = 0;
const check = (label, ok, x = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + x}`); ok ? passed++ : failed++; };
const entry = (role, id) => role.cache.filter((c) => c.msgId === id);
console.log(`interop_refresh_41771: the refresh request against kernel ${oldVer} extracted from v4.177.1`);

const S = await splitScene('interop-refresh-41771', { wOpts: { republishRefresh: true }, lOpts: { Manager: Old, seal: oldSeal } });
const envOf = (k, ts) => buildEnvelope({ topic: S.Lt.desc, message: { k }, seq: k, identity: author, ts });
const reqOf = (env, ts) => buildRefresh({ topicId: idHex(S.Lt.topicId), msgId: env.msgId, pubTs: env.ts, pubSeq: env.seq, ts, identity: author });
const pub = async (node, env, req) => { await node.handlers.get('pubsub:pub')({ topicId: idHex(S.Lt.topicId), json: JSON.stringify(env), ...(req ? { refreshReq: req } : {}) }, S.meta(node)); await S.fab.settle(); };

check('L is the 4.177.1 manager and W is this branch\'s', S.Ln.am instanceof Old && !(S.Ln.am instanceof New) && S.W.am instanceof New && oldVer === '4.177.1', String(oldVer));
await S.stamp(S.W, 1); await S.stamp(S.Ln, 2);
await S.trigger();
check('(setup) the two versions merged: one close, L is W\'s child', S.logs(S.W, 'merge-complete').length === 1 && S.lRole.isRoot === false);

// LIVE FIRST ARRIVAL
const e9 = await envOf(9, S.fab.clock += 10), q9 = await reqOf(e9, S.fab.clock);
const seen = { fanout: 0, msgs: [] };
const f0 = S.Ln.am._fanout.bind(S.Ln.am);
S.Ln.am._fanout = (role, msg, ...r) => { if (msg?.msgId === e9.msgId) { seen.fanout++; seen.msgs.push(msg); } return f0(role, msg, ...r); };
await pub(S.W, e9, q9);
const l9 = entry(S.lRole, e9.msgId);
check('LIVE FIRST ARRIVAL: the 4.177.1 holder caches four fields, no request', l9.length === 1 && !('req' in l9[0]), JSON.stringify(l9[0] && Object.keys(l9[0])));
check('and its live fan-out passes the ORIGINAL entry down, request included', seen.fanout === 1 && seen.msgs[0].req?.opId === q9.opId, JSON.stringify({ fan: seen.fanout, req: !!seen.msgs[0]?.req }));
// HELD DUPLICATE
const e9b = await envOf(9, S.fab.clock += 10), q9b = await reqOf(e9b, S.fab.clock);
await pub(S.W, e9b, q9b);
check('HELD DUPLICATE: a refresh of an id it holds stops at the 4.177.1 holder', entry(S.lRole, e9.msgId).length === 1 && entry(S.lRole, e9.msgId)[0].json === JSON.stringify(e9) && seen.fanout === 1, String(seen.fanout));
check('while the updated root above it did refresh', entry(S.wRole, e9.msgId)[0].req?.opId === q9b.opId);
// REPLAY
const sent = []; const r0 = S.Ln.am._route.bind(S.Ln.am); S.Ln.am._route = (to, type, payload) => { sent.push({ type, payload }); return true; };
S.Ln.am._replayTo(S.lRole, idHex(S.wId), 0, false); S.Ln.am._route = r0;
const rp = sent.filter((f) => f.type === 'pubsub:deliver').flatMap((f) => f.payload.msgs || []).find((m) => m.msgId === e9.msgId);
check('REPLAY: what it sends later is rebuilt from four fields: the older envelope, no request', !!rp && !('req' in rp) && rp.json === JSON.stringify(e9), JSON.stringify(rp && Object.keys(rp)));
// THE UPDATED HOLDER BESIDE IT
const before = entry(S.wRole, e9.msgId)[0];
const r1 = await S.W.am._ingestStamped(S.wRole, { json: rp.json, msgId: rp.msgId, publishTs: before.publishTs + 5000, seq: before.seq + 5 });
check('the updated holder keeps the request it took when the old peer sends the OLDER envelope', r1 === 'held' && entry(S.wRole, e9.msgId)[0] === before && before.req.opId === q9b.opId, String(r1));
check('and reads that request-less copy as covered', S.W.am._bodyCovers(S.wRole, { json: rp.json, msgId: rp.msgId, publishTs: before.publishTs + 5000 }) === true);

console.log(`\ninterop_refresh_41771: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
