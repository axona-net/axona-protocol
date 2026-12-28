#!/usr/bin/env node
// =====================================================================
// probe_renewal_wired.mjs — THE TWO SIDES OF probe_renewal_after_termination
// WIRED TOGETHER (Aster f7383709). A PROBE, not a fence: NOT registered.
//
// Two real AxonaManagers on one manual clock. T is the TERMINAL node for the
// topic (closest id, no role). B is a BACKUP whose root has gone. Every
// routed frame is handed at once to the node it is for: a frame addressed to
// a node id goes to that node, a frame addressed to the topic goes to the
// closer of the two. Nothing is lost, nothing is late, there are no other
// neighbours. Both tick every 5 s, B first, from 0 to 600 s inclusive.
//
//   D  B holds a DELETION RECORD only
//   Dr the same, but the terminal root may choose the backup as its replica
//      (findKClosest names both nodes). D gives it no replica neighbour.
//   M  B holds ONE BODY, UNSIGNED, placed in its cache as
//      fence_topic_terminated places one. Aster's run used a signed body
//      through REPLICATE and saw one pull, one answer, one root. This is
//      NOT that case: the root refuses this body.
//   E  B holds NOTHING (control)
//
// What it asserts is what it prints. The loop in D is the defect shown, not
// a contract: a fix must end it AND keep check D2 (deletion custody).
// Run: TOPIC_LIFETIME=1 node test/probe_renewal_wired.mjs
// =====================================================================
import { AxonaManager } from '../src/pubsub/AxonaManager.js';
import { sealTestDht } from './lib/testCapability.mjs';
import { replicate, gen, idHex, lc, TP, NODE, SELF, T0 } from './lib/lifetimeFixture.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { const b = !!ok; console.log(`  ${b ? '✓' : '✗'} ${label}${b ? '' : ' ' + String(extra)}`); b ? passed++ : failed++; };
const TICK = 5_000, END = 600_000, R_OLD = NODE(1), B_ID = NODE(2), T_ID = SELF;

function pair({ verify = false, replicaNeighbors = false } = {}) {
  const clock = { t: T0 }, nodes = new Map(), wire = [];
  const closest = (target) => [...nodes.keys()].sort((a, b) => ((a ^ target) < (b ^ target) ? -1 : 1))[0];
  const mk = (self, name) => {
    const handlers = new Map(), rows = [];
    const dht = {
      verdictsSupported: true,
      routeMessage: async (target, type, payload) => {
        const dest = nodes.has(target) ? target : (typeof target === 'bigint' ? closest(target) : null);
        const to = dest !== null ? nodes.get(dest) : null;
        wire.push({ from: name, to: to?.name ?? 'nobody', type, payload, at: clock.t });
        if (!to) return { consumed: false };
        const h = to.handlers.get(type);
        if (!h) return { consumed: false };
        const out = await h(payload, { targetId: to.self, isTerminal: true, hopCount: 1, fromId: idHex(self) });
        return out && typeof out === 'object' ? out : { consumed: true };
      },
      getSelfId: () => self,
      onRoutedMessage: (type, h) => handlers.set(type, h), onDirectMessage() {},
      neighbors: () => [], bridgeId: () => null,
      findKClosest: async (target, k = 3) => (replicaNeighbors ? [...nodes.keys()] : [self]).sort((a, b) => ((a ^ target) < (b ^ target) ? -1 : 1)).slice(0, k).map(idHex),
      isTransit: () => false, isIntroduction: () => false, introductionIds: () => [], servingCapable: () => true,
    };
    const am = new AxonaManager({ dht: sealTestDht(dht), topicLifetime: true, rootReplicas: 2, emitLog: (lvl, ev, ctx) => rows.push({ event: String(ev).replace(/^pubsub:/, ''), ctx, at: clock.t }), ...(verify ? { subTerminalVerify: true } : {}) });
    am._now = () => clock.t; am._mono = () => clock.t;
    const n = { name, self, am, handlers, rows, clock, routed: [], log: (ev) => rows.filter((r) => r.event === ev), role: (t) => am.axonRoles.get(t), held: (t) => am.axonRoles.has(t), tick: async () => { await am.refreshTick(); } };
    nodes.set(self, n); return n;
  };
  const T = mk(T_ID, 'T'), B = mk(B_ID, 'B');
  return { T, B, clock, wire, sent: (type, from, to) => wire.filter((w) => w.type === `pubsub:${type}` && (!from || w.from === from) && (!to || w.to === to)) };
}

async function scene(name, topic, { tomb = false, body = false, replicaNeighbors = false }) {
  const w = pair({ replicaNeighbors }); const { T, B, clock } = w;
  // B becomes a backup of R_OLD, which then sends nothing more. R_OLD is not a node of this world.
  const dels = tomb ? [{ del: true, msgId: 'dead', killTs: T0, signer: null, seq: 1, publishTs: T0 }] : [];
  await replicate({ am: B.am, self: B.self }, topic, R_OLD, { gen: gen(R_OLD, 1), issuedAt: T0, dels });
  const r0 = B.role(topic);
  if (body) { r0.cache.push({ msgId: 'b1', publishTs: T0, json: '{}', bytes: 80 }); r0.cacheIds.add('b1'); }
  const start = { lastTs: r0?.lastTs ?? null, backupOf: r0?.backupOf ? String(r0.backupOf).slice(0, 10) : null, cache: r0?.cache.length ?? null, tombs: r0?.tombstones.size ?? null };
  w.wire.length = 0;
  // The world yields (found 2026-12-26 with probe_renewal_stages): the kernel ingests inline only inside a short slice of real
  // time, then queues, and a queue needs the event loop. After each node's tick: a macrotask, then both ingest queues run dry.
  const settle = async () => { for (let i = 0; i < 3; i++) { await new Promise((r) => setImmediate(r)); await B.am._ingestIdle(); await T.am._ingestIdle(); } };
  const births = [], snap = {}; let wasRoot = false;
  for (let at = 0; at <= END; at += TICK) {
    clock.t = T0 + at;
    await B.tick(); await settle(); await T.tick(); await settle();
    const isRoot = T.role(topic)?.isRoot === true;
    if (isRoot && !wasRoot) births.push(at / 1000);
    wasRoot = isRoot;
    if (at === 100_000 || at === 180_000 || at === 300_000) snap[at / 1000 + 's'] = { Ttombs: T.role(topic)?.tombstones.size ?? null, Tcache: T.role(topic)?.cache.length ?? null, Btombs: B.role(topic)?.tombstones.size ?? null, BbackupOf: B.role(topic)?.backupOf ? String(B.role(topic).backupOf).slice(-5) : null, BstandbyGen: B.role(topic)?.standbyGen?.root?.slice(-5) ?? null };
  }
  const th = idHex(topic), mine = (x) => x.payload?.topicId === th;
  const end = B.role(topic);
  const out = {
    start, snap, replicateTtoB: w.sent('replicate', 'T', 'B').filter(mine).length,
    subsFromB: w.sent('sub', 'B').filter(mine).length,
    rootBornAtS: births,
    rootFormedRows: T.log('root-formed').length,
    deliverTtoB: w.sent('deliver', 'T', 'B').filter(mine).length,
    refusalsAtT: T.log('seat-refused-dismantling').length,
    noticesSentByT: w.sent('topicterminated', 'T').filter(mine).length, noticeRows: T.log('topic-terminated-sent').length,
    ignoredAtB: B.log('terminated-ignored').map((r) => r.ctx.why).reduce((m, k) => (m[k] = (m[k] || 0) + 1, m), {}),
    pullupFromT: w.sent('pullup', 'T').filter(mine).length, replayupFromB: w.sent('replayup', 'B').filter(mine).length,
    lapsedAtB: B.log('standby-lapsed').length,
    endB: { held: B.held(topic), isRoot: end?.isRoot ?? null, backupOf: end?.backupOf ? String(end.backupOf).slice(0, 10) : null, cache: end?.cache.length ?? null, tombs: end?.tombstones.size ?? null },
    endT: { held: T.held(topic), isRoot: T.role(topic)?.isRoot ?? null, cache: T.role(topic)?.cache.length ?? null, tombs: T.role(topic)?.tombstones.size ?? null },
    wireTypes: [...new Set(w.wire.filter(mine).map((x) => `${x.from}>${x.to} ${x.type.replace('pubsub:', '')}`))],
  };
  console.log(`     ${name}: ${JSON.stringify(out)}`);
  const sec = (r) => Math.round((r.at - T0) / 1000);
  console.log(`     ${name}: timeline T ${JSON.stringify(T.rows.filter((r) => /root-formed|topic-terminating|topic-terminated$|role-terminated|drop-bad-replayup|tombstone|obligation/.test(r.event)).map((r) => sec(r) + 's ' + r.event + (r.ctx?.why ? ':' + r.ctx.why : '') + (r.ctx?.reason ? ':' + r.ctx.reason : '')).slice(0, 14))}; B ${JSON.stringify(B.rows.filter((r) => /terminated|lapsed|obligation|rehomed|role-|tombstone/.test(r.event)).map((r) => sec(r) + 's ' + r.event + (r.ctx?.why ? ':' + r.ctx.why : '')).slice(0, 12))}; B start lastTs ${start.lastTs}; first SUB hw ${w.sent('sub', 'B').filter(mine)[0]?.payload.hw} lw ${w.sent('sub', 'B').filter(mine)[0]?.payload.lw}; last SUB from B at ${Math.round(((w.sent('sub', 'B').filter(mine).at(-1)?.at ?? T0) - T0) / 1000)} s`);
  return out;
}

console.log('probe_renewal_wired: a backup whose root has gone, wired to the terminal node of its topic (0 to 600 s, 5 s ticks, nothing lost)');
const D = await scene('D deletion record only', TP(1), { tomb: true });
const Dr = await scene('Dr deletion record only, and the terminal root may take the backup as its replica', TP(4), { tomb: true, replicaNeighbors: true });
const M = await scene('M one body', TP(2), { body: true });
const E = await scene('E nothing held', TP(3), {});
check('E CONTROL: a backup holding nothing lapses, stops asking, and its role is gone at 600 s', E.lapsedAtB >= 1 && E.endB.held === false, JSON.stringify(E.endB));
// D WAS THE DEFECT (three roots in ten minutes, no pull, the backup asking for ever). With fix/obligation-loop it is the designed end.
check('D1 NO LOOP (was the defect): the terminal node roots the deletion-only topic ONCE in ten minutes, though its own table names no neighbour', D.rootBornAtS.length === 1, JSON.stringify({ births: D.rootBornAtS, subs: D.subsFromB }));
check('D2 THE DESIGNED END (rule 4.5): the root holds the deletion record while it lives, both roles are gone at 600 s, and the record went with the generation that took it. D2 used to say the backup must still hold it at 600 s; that was the loop described as a virtue', D.snap['100s'].Ttombs === 1 && D.endB.held === false && D.endT.held === false, JSON.stringify({ snap: D.snap, endB: D.endB, endT: D.endT }));
check('D3 A PULL IS TRIGGERED BY THE STANDBY SEAT: the root asks the backup that is subscribing to it, and the backup answers', D.pullupFromT >= 1 && D.replayupFromB >= 1, JSON.stringify({ pullup: D.pullupFromT, replayup: D.replayupFromB }));
check('Dr WHEN THE TERMINAL ROOT MAY TAKE THE BACKUP AS ITS REPLICA, THERE IS NO LOOP AND NO DELETION RECORD LEFT (the designed end: topicLifetime rule 4.5, a deletion record does not hold a topic open; the root pulls through its empty-root probe, not through replica adoption): the root replicates to the backup, the backup re-principals to it, the root pulls and holds the deletion record (1 at 100 s and at 180 s), terminates the topic at 185 s with that record in hand, the backup obeys, and at 300 s neither node holds the topic or the record. One birth', Dr.rootBornAtS.length === 1 && Dr.replicateTtoB >= 1 && Dr.snap['180s'].Ttombs === 1 && Dr.snap['300s'].Ttombs === null && Dr.snap['300s'].Btombs === null && Dr.endB.held === false && Dr.endT.held === false, JSON.stringify({ births: Dr.rootBornAtS, snap: Dr.snap, endB: Dr.endB, endT: Dr.endT }));
check('M IS NOT ASTER\'S BODY CASE: the body here is unsigned, the root refuses every answer (drop-bad-replayup), and so it shows something else: a backup holding a body the root will not take makes the same loop, with a pull and an answer on every tick. Births more than one, the root empty at the end, the backup still holding its body', M.rootBornAtS.length >= 2 && M.pullupFromT > 100 && M.replayupFromB > 100 && M.endT.cache === 0 && M.endB.cache === 1, JSON.stringify({ pullup: M.pullupFromT, replayup: M.replayupFromB, endT: M.endT, endB: M.endB, births: M.rootBornAtS }));
console.log(`\nprobe_renewal_wired: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
