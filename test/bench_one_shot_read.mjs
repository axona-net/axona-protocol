#!/usr/bin/env node
// =====================================================================
// bench_one_shot_read.mjs — One-Shot Read v0.2 measurement (axona-docs
// d4a99b7), on an ISOLATED in-process network where every node runs this
// candidate kernel. Not in the test manifest: it measures, it does not gate.
//
// Three reads, each on a fresh network of N real AxonaPeers over SimNetwork,
// ring links at distances 1, 2 and 4 (multi-hop):
//   pull     today's T.PULL (oneShotRead off)
//   once     T.SUB { once: true } (oneShotRead on at every node)
//   subunsub the control: peer.sub(...) until the body arrives, then unsub
// Cases (One-Shot Read v0.2, "What must be measured first"):
//   exact-cold   a far reader asks for one msgId
//   exact-warm   the same reader asks again
//   latest       the newest message
//   miss         a msgId nobody holds
//   burst        BURST latest reads on topics that do not exist (author-class
//                lookups of senders who never published one)
//   readback     a reader that already subscribes to the topic reads one id
// Per case: frames sent by all peers, payload bytes, latency, and the change
// in roles, seated subscribers, attachments and the reader's subscriptions.
// Run: node test/bench_one_shot_read.mjs [reps]
// =====================================================================
import {
  AxonaPeer, AxonaDomain, NeuronNode, Synapse, SimNetwork, simTransport,
  createNodeIdentity, createAuthorIdentity, clz264,
} from '../src/index.js';

const N = 16, MSGS = 5, BURST = 20, REPS = Number(process.argv[2] || 3);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const LAT = 38, LNG = -77;

async function makePeer(network, domain) {
  const identity = await createNodeIdentity({ lat: LAT, lng: LNG });
  const transport = simTransport({ network, identity, heartbeatMs: 0 });
  await transport.start(identity.id);
  const node = new NeuronNode({ id: BigInt('0x' + identity.id), lat: LAT, lng: LNG });
  node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: identity, transport });
  await peer.start();
  peer._requireAxonaManager?.('one-shot-bench');
  return { peer, node, hex: identity.id, big: node.id };
}

async function network(oneShot) {
  const net = new SimNetwork(), domain = new AxonaDomain(), peers = [];
  for (let i = 0; i < N; i++) peers.push(await makePeer(net, domain));
  const link = async (a, b) => {
    if (a.node.synaptome.has(b.big)) return;
    const s1 = new Synapse({ peerId: b.big, latencyMs: 1, stratum: clz264(a.big ^ b.big) }); s1.weight = 0.5; s1.inertia = 0; a.node.synaptome.set(b.big, s1);
    const s2 = new Synapse({ peerId: a.big, latencyMs: 1, stratum: clz264(b.big ^ a.big) }); s2.weight = 0.5; s2.inertia = 0; b.node.synaptome.set(a.big, s2);
    await a.peer._transport.openConnection(b.hex);
  };
  for (let i = 0; i < N; i++) for (const d of [1, 2, 4]) await link(peers[i], peers[(i + d) % N]);
  const meter = { frames: 0, bytes: 0, kinds: new Map() };
  for (const p of peers) {
    const t = p.peer._transport, orig = t.send.bind(t);
    t.send = (peerId, type, payload) => { meter.frames++; const kk = type + (payload?.type ? ':' + payload.type : ''); meter.kinds.set(kk, (meter.kinds.get(kk) || 0) + 1); try { meter.bytes += JSON.stringify(payload ?? null).length; } catch { /* */ } return orig(peerId, type, payload); };
    p.peer._requireAxonaManager('one-shot-bench')._oneShotRead = oneShot;
  }
  await wait(200);
  return { peers, meter };
}

function state(peers, reader) {
  let roles = 0, subs = 0, attach = 0;
  for (const p of peers) {
    const am = p.peer._requireAxonaManager('one-shot-bench');
    roles += am.axonRoles.size;
    for (const r of am.axonRoles.values()) subs += r.subscribers?.size || 0;
    attach += am._attach?.size || 0;
  }
  const ram = reader.peer._requireAxonaManager('one-shot-bench');
  return { roles, subs, attach, readerSubs: ram.mySubscriptions.size };
}

async function measure(peers, meter, reader, fn) {
  const s0 = state(peers, reader), f0 = meter.frames, b0 = meter.bytes, t0 = Date.now(); const k0 = new Map(meter.kinds);
  const result = await fn();
  const ms = Date.now() - t0;
  await wait(300);                                    // let trailing frames land before counting
  const s1 = state(peers, reader);
  const kinds = [...meter.kinds].map(([k, v]) => [k, v - (k0.get(k) || 0)]).filter(([, v]) => v > 0).sort((a, b) => b[1] - a[1]);
  return { frames: meter.frames - f0, bytes: meter.bytes - b0, ms, result, kinds,
    dRoles: s1.roles - s0.roles, dSubs: s1.subs - s0.subs, dAttach: s1.attach - s0.attach, dReaderSubs: s1.readerSubs - s0.readerSubs };
}

async function readBySub(reader, topic, wantId, timeoutMs) {
  let got = null;
  await new Promise(async (resolve) => {
    const timer = setTimeout(resolve, timeoutMs);
    await reader.peer.sub(topic, (env) => { if (!got && (!wantId || env?.msgId === wantId)) { got = env; clearTimeout(timer); resolve(); } }, { since: wantId ? 'all' : 'latest' });
  });
  await reader.peer.unsub(topic);
  return got ? 'hit' : 'none';
}

async function run(mode) {
  const { peers, meter } = await network(mode === 'once');
  const author = await createAuthorIdentity();
  const pubr = peers[0], reader = peers[N / 2], watcher = peers[N / 2 + 1];
  const topic = { region: 'useast', name: `one-shot-bench-${Math.floor(Math.random() * 1e9)}` };
  const ids = [];
  for (let k = 0; k < MSGS; k++) { ids.push(await pubr.peer.pub(topic, { k }, { signWith: author })); await wait(60); }
  await wait(400);
  const read = (who, id) => mode === 'subunsub'
    ? readBySub(who, topic, id, 3000)
    : who.peer.pull(id, { topic, timeoutMs: 3000 }).then((e) => (e ? 'hit' : 'none'), (e) => 'err:' + (e?.code || e?.message));
  const out = {};
  out['exact-cold'] = await measure(peers, meter, reader, () => read(reader, ids[1]));
  out['exact-warm'] = await measure(peers, meter, reader, () => read(reader, ids[1]));
  out.latest = await measure(peers, meter, reader, () => read(reader, null));
  out.miss = await measure(peers, meter, reader, () => (mode === 'subunsub'
    ? readBySub(reader, topic, 'f'.repeat(64), 1000)
    : reader.peer.pull('f'.repeat(64), { topic, timeoutMs: 1000 }).then((e) => (e ? 'hit' : 'none'))));
  out.burst = await measure(peers, meter, reader, async () => {
    let hits = 0;
    for (let k = 0; k < BURST; k++) {
      const t = { region: 'useast', name: `one-shot-absent-${k}-${Math.floor(Math.random() * 1e9)}` };
      const r = mode === 'subunsub' ? await readBySub(reader, t, null, 300) : await reader.peer.pull(null, { topic: t, timeoutMs: 1000 }).then((e) => (e ? 'hit' : 'none'));
      if (r === 'hit') hits++;
    }
    return `${hits}/${BURST} hit`;
  });
  await watcher.peer.sub(topic, () => {}, { since: 'latest' });
  await wait(400);
  out.readback = await measure(peers, meter, watcher, () => read(watcher, ids[3]));
  for (const p of peers) { try { await p.peer.stop?.(); } catch { /* */ } }
  return out;
}

const keepAlive = setInterval(() => {}, 1000);   // pull timers are unref'd; keep the process up while a read waits
const median = (xs) => { const s = [...xs].sort((a, b) => a - b); return s[Math.floor(s.length / 2)]; };
const modes = ['pull', 'once', 'subunsub'];
const all = {};
for (const m of modes) { all[m] = []; for (let r = 0; r < REPS; r++) all[m].push(await run(m)); }
const cases = Object.keys(all.pull[0]);
console.log(`bench_one_shot_read: N=${N} peers, ring links 1/2/4, ${MSGS} messages, burst ${BURST}, ${REPS} reps, medians`);
console.log('case        mode      frames  bytes   ms    dRoles dSubs dAttach dReaderSubs  result');
for (const c of cases) for (const m of modes) {
  const rs = all[m].map((x) => x[c]);
  const row = ['frames', 'bytes', 'ms', 'dRoles', 'dSubs', 'dAttach', 'dReaderSubs'].map((k) => median(rs.map((x) => x[k])));
  console.log(`${c.padEnd(11)} ${m.padEnd(9)} ${String(row[0]).padStart(6)} ${String(row[1]).padStart(6)} ${String(row[2]).padStart(5)}  ${String(row[3]).padStart(6)} ${String(row[4]).padStart(5)} ${String(row[5]).padStart(7)} ${String(row[6]).padStart(11)}  ${rs.map((x) => x.result).join(',')}`);
}
console.log('\nframe kinds, first rep:');
for (const c of cases) for (const m of modes) console.log(`${c.padEnd(11)} ${m.padEnd(9)} ${all[m][0][c].kinds.slice(0, 5).map(([k, v]) => `${k.replace('route_msg:pubsub:', '')}=${v}`).join(' ')}`);
process.exit(0);
