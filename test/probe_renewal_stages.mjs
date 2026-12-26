#!/usr/bin/env node
// =====================================================================
// probe_renewal_stages.mjs — THE WAY OUT OF THE OBLIGATION LOOP, STAGE BY
// STAGE (Aster 511ea412). A PROBE, not a fence: NOT registered.
//
// probe_renewal_wired.mjs showed two ends for a backup whose root has gone and
// which holds only a DELETION RECORD: a loop (scene D), and a clean end when
// the new root may take the backup as its replica (scene Dr). This file takes
// the clean end apart. Between the old root going and the topic ending there
// are FOUR frames that must each arrive:
//
//   1 DISCOVERY         T, the new empty root, asks B what it holds   PULLUP    T>B
//   2 DELETION RECEIPT  B answers with its deletion record            REPLAYUP  B>T
//   3 REAPPOINTMENT     T names B its backup, for T's own generation  REPLICATE T>B
//   4 NOTICE RECEIPT    T ends the topic and tells B                  TOPICTERMINATED T>B
//
// Each stage is asserted apart, and each has a TWIN in which that one frame
// is withheld every time it is sent (the sender is told it was not taken).
// CONTINUITY is read at every tick: is the deletion record held by at least
// one node, from the first tick until the root that holds it ends?
//
// TRANSIENT LOSS: the first 1, 2 or 3 matching frames are withheld and every later one is delivered. SILENT LOSS: the
// sender is told the frame was taken. Both from Aster d8f1d580, whose figures these scenes reproduce.
//
// S is the control with a SIGNED body on a real topic (mergeFixture.signedPub),
// sent to B through REPLICATE as a root sends one.
//
// Same world as the wired probe: two real AxonaManagers, one manual clock,
// every routed frame handed at once to the node it is for, 5 s ticks, B first,
// 0 to 600 s inclusive. What it asserts is what it prints.
// Run: TOPIC_LIFETIME=1 node test/probe_renewal_stages.mjs
// =====================================================================
import { AxonaManager } from '../src/pubsub/AxonaManager.js';
import { sealTestDht } from './lib/testCapability.mjs';
import { replicate, gen, idHex, lc, TP, NODE, SELF, T0 } from './lib/lifetimeFixture.mjs';
import { realTopic, signedPub } from './lib/mergeFixture.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { const b = !!ok; console.log(`  ${b ? '✓' : '✗'} ${label}${b ? '' : ' ' + String(extra)}`); b ? passed++ : failed++; };
const TICK = 5_000, END = 600_000;

function pair({ tId = SELF, bId = NODE(2), withhold = null, silent = false, neighbors = true } = {}) {
  const clock = { t: T0 }, nodes = new Map(), wire = [];
  const closest = (target) => [...nodes.keys()].sort((a, b) => ((a ^ target) < (b ^ target) ? -1 : 1))[0];
  const mk = (self, name) => {
    const handlers = new Map(), rows = [];
    const dht = {
      verdictsSupported: true,
      routeMessage: async (target, type, payload) => {
        const dest = nodes.has(target) ? target : (typeof target === 'bigint' ? closest(target) : null);
        const to = dest !== null ? nodes.get(dest) : null;
        const w = { from: name, to: to?.name ?? 'nobody', type: type.replace('pubsub:', ''), payload, at: clock.t, withheld: false };
        wire.push(w);
        if (!to) return { consumed: false };
        if (withhold && withhold(w)) { w.withheld = true; return { consumed: silent }; }   // silent: the sender is told the frame was taken, and it was not
        const h = to.handlers.get(type);
        if (!h) return { consumed: false };
        const out = await h(payload, { targetId: to.self, isTerminal: true, hopCount: 1, fromId: idHex(self) });
        return out && typeof out === 'object' ? out : { consumed: true };
      },
      getSelfId: () => self,
      onRoutedMessage: (type, h) => handlers.set(type, h), onDirectMessage() {},
      neighbors: () => [], bridgeId: () => null,
      findKClosest: async (target, k = 3) => (neighbors ? [...nodes.keys()] : [self]).sort((a, b) => ((a ^ target) < (b ^ target) ? -1 : 1)).slice(0, k).map(idHex),
      isTransit: () => false, isIntroduction: () => false, introductionIds: () => [], servingCapable: () => true,
    };
    const am = new AxonaManager({ dht: sealTestDht(dht), topicLifetime: true, rootReplicas: 2, emitLog: (lvl, ev, ctx) => rows.push({ event: String(ev).replace(/^pubsub:/, ''), ctx, at: clock.t }) });
    am._now = () => clock.t; am._mono = () => clock.t;
    const n = { name, self, am, handlers, rows, clock, log: (ev) => rows.filter((r) => r.event === ev), role: (t) => am.axonRoles.get(t), held: (t) => am.axonRoles.has(t), tick: async () => { await am.refreshTick(); } };
    nodes.set(self, n); return n;
  };
  const T = mk(tId, 'T'), B = mk(bId, 'B');
  return { T, B, clock, wire };
}

const FRAME = { discovery: ['pullup', 'T', 'B'], receipt: ['replayup', 'B', 'T'], reappointment: ['replicate', 'T', 'B'], notice: ['topicterminated', 'T', 'B'] };
const is = (w, [type, from, to]) => w.type === type && w.from === from && w.to === to;

async function scene(name, { topic, tId, bId, rOld, tomb = false, msgs = [], without = null, lose = Infinity, silent = false, neighbors = true, inject = null }) {
  const th = idHex(topic), mine = (x) => x.payload?.topicId === th;
  // `lose`: only the FIRST n matching frames are withheld, and every later one is delivered (Aster d8f1d580)
  let lost = 0;
  const w = pair({ tId, bId, silent, neighbors, withhold: without ? (x) => mine(x) && is(x, FRAME[without]) && lost++ < lose : null }); const { T, B, clock } = w;
  if (typeof msgs === 'function') msgs = await msgs({ clock });
  const dels = tomb ? [{ del: true, msgId: 'dead', killTs: T0, signer: null, seq: 1, publishTs: T0 }] : [];
  await replicate({ am: B.am, self: B.self }, topic, rOld, { gen: gen(rOld, 1), issuedAt: T0, dels, msgs });
  const r0 = B.role(topic);
  const start = { backupOf: r0?.backupOf ? String(r0.backupOf).slice(-5) : null, cache: r0?.cache.length ?? null, tombs: r0?.tombstones.size ?? null };
  w.wire.length = 0;
  // THE WORLD MUST YIELD. The kernel ingests inline only inside a short slice of REAL time that a macrotask ends, and queues
  // after it. A loop of awaits that never reaches the event loop leaves that queue unrun, and an answer that was sent then
  // reads as an answer that was ignored. After each node's tick: a macrotask, then both ingest queues run dry.
  const settle = async () => { for (let i = 0; i < 3; i++) { await new Promise((r) => setImmediate(r)); await B.am._ingestIdle(); await T.am._ingestIdle(); } };
  const tHex = lc(idHex(T.self)), births = [], first = {}, gaps = [], deadGaps = []; let wasRoot = false, endAt = null, tombKeys = null, newSeen = false, newAtRoot = false, newLostAt = null;
  const mark = (k, at) => { if (first[k] === undefined) first[k] = at / 1000; };
  for (let at = 0; at <= END; at += TICK) {
    clock.t = T0 + at;
    if (inject && at === inject.atS * 1000) await inject.fn({ B, T, topic, rOld, clock });   // a late delivery to the backup, before this tick
    await B.tick(); await settle(); await T.tick(); await settle();
    const tr = T.role(topic), br = B.role(topic), isRoot = tr?.isRoot === true;
    if (isRoot && !wasRoot) births.push(at / 1000);
    wasRoot = isRoot;
    if ((tr?.tombstones.size ?? 0) + (tr?.cache.length ?? 0) > 0) mark('TholdsRecord', at);
    if (br && br.backupOf && lc(String(br.backupOf)) === tHex) mark('BbackupOfT', at);
    if (first.BbackupOfT !== undefined && !B.held(topic)) mark('BroleGoneAfterReappointment', at);
    const heldBy = [(tr?.tombstones.size ?? 0) + (tr?.cache.length ?? 0) > 0 ? 'T' : null, (br?.tombstones.size ?? 0) + (br?.cache.length ?? 0) > 0 ? 'B' : null].filter(Boolean);
    if (endAt === null && !T.held(topic) && !B.held(topic)) endAt = at / 1000;
    if (endAt === null && heldBy.length === 0) gaps.push(at / 1000);
    // THE SPECIFIC LIVE DELETION (Aster d8f1d580): the record of 'dead', not yet expired, at T or at B. Any other cache entry does not count.
    const live = (r) => { const tb = r?.tombstones.get('dead'); const exp = tb ? (tb.expiresAt ?? tb.exp ?? tb.expires ?? null) : null; if (tb && tombKeys === null) tombKeys = Object.keys(tb).join(','); return !!tb && (exp === null || exp > clock.t); };
    if (tomb && endAt === null && !live(tr) && !live(br)) deadGaps.push(at / 1000);
    // a SECOND deletion, 'new', from the tick it exists: is it held live by anyone, and by the root?
    const liveNew = (r) => { const tb = r?.tombstones.get('new'); return !!tb && (tb.exp == null || tb.exp > clock.t); };
    if (liveNew(br) || liveNew(tr)) { newSeen = true; if (liveNew(tr)) newAtRoot = true; } else if (newSeen && newLostAt === null) newLostAt = at / 1000;
  }
  const frames = {}; for (const [k, f] of Object.entries(FRAME)) { const all = w.wire.filter((x) => mine(x) && is(x, f)); frames[k] = { sent: all.length, withheld: all.filter((x) => x.withheld).length, firstS: all.length ? (all[0].at - T0) / 1000 : null }; }
  const end = B.role(topic), te = T.role(topic);
  const out = { start, frames, first, rootBornAtS: births, bothGoneAtS: endAt, recordHeldByNobodyAtS: gaps.slice(0, 6), gapTicks: gaps.length, deadGapTicks: deadGaps.length, tombKeys, newSeen, newAtRoot, newLostAtS: newLostAt, endBtombs: [...(B.role(topic)?.tombstones.keys() ?? [])],
    delivered: Object.fromEntries(Object.entries(FRAME).map(([k, f]) => { const x = w.wire.find((y) => mine(y) && is(y, f) && !y.withheld); return [k, x ? (x.at - T0) / 1000 : null]; })),
    subsFromB: w.wire.filter((x) => mine(x) && x.type === 'sub' && x.from === 'B').length,
    ignoredAtB: B.log('terminated-ignored').map((r) => r.ctx.why).reduce((m, k) => (m[k] = (m[k] || 0) + 1, m), {}),
    probeRows: T.log('empty-root-probe').length, replayupCarried: (() => { const x = w.wire.find((y) => mine(y) && y.type === 'replayup'); return x ? { msgs: x.payload.msgs?.length ?? 0, dels: x.payload.dels?.length ?? 0 } : null; })(),
    endB: { held: B.held(topic), isRoot: end?.isRoot ?? null, backupOf: end?.backupOf ? String(end.backupOf).slice(-5) : null, cache: end?.cache.length ?? null, tombs: end?.tombstones.size ?? null },
    endT: { held: T.held(topic), isRoot: te?.isRoot ?? null, cache: te?.cache.length ?? null, tombs: te?.tombstones.size ?? null },
    wireTypes: [...new Set(w.wire.filter(mine).map((x) => `${x.from}>${x.to} ${x.type}${x.withheld ? ' (withheld)' : ''}`))],
    dropRows: [...new Set(T.rows.concat(B.rows).filter((r) => /^drop-|refus/.test(r.event)).map((r) => r.event + (r.ctx?.why ? ':' + r.ctx.why : '')))] };
  console.log(`     ${name}: ${JSON.stringify(out)}`);
  return out;
}

console.log('probe_renewal_stages: the four frames between a gone root and the end of its topic, each withheld in turn (0 to 600 s, 5 s ticks)');
const base = (k) => ({ topic: TP(k), tId: SELF, bId: NODE(2), rOld: NODE(1), tomb: true });
const ALL = await scene('ALL four frames arrive', base(11));
const noDisc = await scene('1x discovery withheld', { ...base(12), without: 'discovery' });
const noRcpt = await scene('2x deletion receipt withheld', { ...base(13), without: 'receipt' });
const noAppt = await scene('3x reappointment withheld', { ...base(14), without: 'reappointment' });
const noNote = await scene('4x notice withheld', { ...base(15), without: 'notice' });
// TRANSIENT LOSS (Aster d8f1d580): the first 1, 2 or 3 matching frames withheld, every later one delivered.
const lossy = {}; let tk = 20;
for (const stage of Object.keys(FRAME)) for (const n of [1, 2, 3]) lossy[`${stage}:${n}`] = await scene(`first ${n} ${stage} lost`, { ...base(tk++), without: stage, lose: n });
// SILENT LOSS: the notice is withheld every time and the sender is told each one was taken.
const quiet = await scene('4s notice lost silently, every time', { ...base(tk++), without: 'notice', silent: true });
const quiet1 = await scene('4s1 first notice lost silently', { ...base(tk++), without: 'notice', lose: 1, silent: true });
// THE PRODUCTION FORM (scene D of the wired probe): the new root's findKClosest names ONLY itself, so it has no replica
// neighbour and, before the fix, no candidate to ask. The backup is known to it all the same: its standby SUB arrives every tick.
const alone = await scene('Dn the root knows no neighbour but the standby that keeps subscribing', { ...base(tk++), neighbors: false });
const L = await realTopic('probe/renewal-stages-signed');
const signed = { topic: L.topicId, tId: L.self, bId: L.far, rOld: L.publisher, msgs: async (ctx) => { const w = await signedPub(ctx, L.desc, 7); return [{ msgId: w.msgId, json: w.json, publishTs: ctx.clock.t }]; } };
const S = await scene('S a SIGNED body, all frames arrive', signed);
const J = JSON.stringify, f = (o, k) => o.frames[k];
const loops = (o) => o.rootBornAtS.length >= 2 && o.bothGoneAtS === null && o.endB.held === true && o.endB.tombs === 1 && o.endT.isRoot === true;
const tail = (o) => J({ frames: o.frames, first: o.first, born: o.rootBornAtS, gone: o.bothGoneAtS, endB: o.endB, endT: o.endT, ignored: o.ignoredAtB, gaps: o.gapTicks });

check('1 DISCOVERY: at the first tick the new empty root asks the backup what it holds (a PULLUP from its empty-root probe), and the frame is taken', f(ALL, 'discovery').sent >= 1 && f(ALL, 'discovery').firstS === 0 && f(ALL, 'discovery').withheld === 0 && ALL.probeRows >= 1, tail(ALL));
check('2 DELETION RECEIPT: the backup answers with its one deletion record and no body, and the root holds the record at that tick', f(ALL, 'receipt').sent >= 1 && ALL.replayupCarried?.dels === 1 && ALL.replayupCarried.msgs === 0 && ALL.first.TholdsRecord === 0, tail(ALL));
check('3 REAPPOINTMENT: the root replicates to the backup and the backup is then a backup of THAT root, not of the one that went', f(ALL, 'reappointment').sent >= 1 && ALL.first.BbackupOfT === 0 && ALL.start.backupOf !== null, tail(ALL));
check('4 NOTICE RECEIPT: the root ends the topic and tells the backup (first at 185 s), the backup obeys because the notice names its own appointment, and its role is gone 5 s later', f(ALL, 'notice').sent >= 1 && f(ALL, 'notice').firstS === 185 && ALL.first.BroleGoneAfterReappointment === 190 && Object.keys(ALL.ignoredAtB).length === 0, tail(ALL));
check('5 THE DESIGNED END (rule 4.5: a deletion record does not hold a topic open): ONE root in ten minutes, and at 200 s neither node holds a role for the topic', ALL.rootBornAtS.length === 1 && ALL.bothGoneAtS === 200 && ALL.endB.held === false && ALL.endT.held === false, tail(ALL));
check('6 CONTINUITY DURING THE TRANSFER: at every tick from the first until both roles are gone, at least one of the two holds the deletion record', ALL.gapTicks === 0, J(ALL.recordHeldByNobodyAtS));

check('1x DISCOVERY WITHHELD (the defect shown, as in scene D of the wired probe): no answer, no reappointment; the root ends empty and is born again (three roots in ten minutes); its notices name a generation the backup was never appointed by and are ignored; the backup still holds its record at 600 s',
  f(noDisc, 'discovery').withheld === f(noDisc, 'discovery').sent && f(noDisc, 'receipt').sent === 0 && f(noDisc, 'reappointment').sent === 0 && loops(noDisc) && noDisc.rootBornAtS.length === 3 && noDisc.ignoredAtB['foreign-generation'] >= 1 && noDisc.endT.tombs === 0, tail(noDisc));
check('2x DELETION RECEIPT WITHHELD: the root asks and the backup answers, the answer does not arrive, and everything after is as 1x. The root never holds the record and so never replicates',
  f(noRcpt, 'discovery').sent >= 1 && f(noRcpt, 'receipt').withheld === f(noRcpt, 'receipt').sent && f(noRcpt, 'receipt').sent >= 1 && noRcpt.first.TholdsRecord === undefined && f(noRcpt, 'reappointment').sent === 0 && loops(noRcpt) && noRcpt.ignoredAtB['foreign-generation'] >= 1, tail(noRcpt));
check('4x NOTICE WITHHELD (Aster: the NEW appointment): the backup is a backup of the new root and nothing is ignored, because nothing arrives. The root ends, the backup asks, the root is born again. A backup whose appointing root has ended has no other way to learn it',
  noNote.first.TholdsRecord === 0 && noNote.first.BbackupOfT === 0 && f(noNote, 'notice').withheld === f(noNote, 'notice').sent && f(noNote, 'notice').sent >= 1 && Object.keys(noNote.ignoredAtB).length === 0 && noNote.endB.backupOf !== noNote.start.backupOf && loops(noNote), tail(noNote));
check('CUSTODY IN EVERY TWIN (must stay true under any fix): with any one frame withheld the deletion record is held by at least one node at every tick for ten minutes. What is missing is an END, not the record', [noDisc, noRcpt, noNote].every((o) => o.gapTicks === 0 && o.endB.tombs === 1) && noAppt.deadGapTicks === 0, J([noDisc, noRcpt, noAppt, noNote].map((o) => [o.gapTicks, o.endB.tombs])));
check('S CONTROL, A SIGNED BODY (Aster 511ea412; mergeFixture.signedPub through REPLICATE): one pull, one answer carrying the body, ONE root that holds it with the backup re-appointed to it, no notice, and both still hold their roles at 600 s. A body is a reason for the topic to live. A deletion record is not, and that is the case with no end',
  S.start.cache === 1 && f(S, 'discovery').sent === 1 && f(S, 'receipt').sent === 1 && S.replayupCarried?.msgs === 1 && S.rootBornAtS.length === 1 && S.first.TholdsRecord === 0 && S.first.BbackupOfT === 0 && f(S, 'notice').sent === 0 && S.endT.isRoot === true && S.endT.cache === 1 && S.endB.cache === 1 && S.bothGoneAtS === null, tail(S));

// ── transient loss, the 2/3 boundary, silent loss (Aster d8f1d580) ──
const lo = (k) => lossy[k], once = (o) => o.rootBornAtS.length === 1 && o.bothGoneAtS === 200, twice = (o) => J(o.rootBornAtS) === '[0,205]' && o.bothGoneAtS === 405;
const brief = (ks) => J(ks.map((k) => [k, lo(k).rootBornAtS, lo(k).bothGoneAtS, lo(k).delivered]));
const ONE_TWO = Object.keys(lossy).filter((k) => /:[12]$/.test(k));
check('T1 THE FIRST ONE OR TWO FRAMES LOST, AT ANY STAGE: one root, both roles gone at 200 s, as when nothing is lost. Discovery, receipt and reappointment are retried at 5 s and 10 s; the notice lands at 190 s or 195 s',
  ONE_TWO.length === 8 && ONE_TWO.every((k) => once(lo(k))) && lo('discovery:1').delivered.discovery === 5 && lo('discovery:2').delivered.discovery === 10 && lo('receipt:1').delivered.receipt === 5 && lo('receipt:2').delivered.receipt === 10
  && lo('reappointment:1').delivered.reappointment === 5 && lo('reappointment:2').delivered.reappointment === 10 && lo('notice:1').delivered.notice === 190 && lo('notice:2').delivered.notice === 195, brief(ONE_TWO));
check('T2 THE 2/3 BOUNDARY: three is all the tries one generation makes for discovery, for receipt and for the notice. With the first three lost the root ends, a second root is born at 205 s, the frame is delivered in THAT cycle (205 s; the notice at 390 s), and both roles are gone at 405 s. Two roots, not three, and an end',
  twice(lo('discovery:3')) && lo('discovery:3').delivered.discovery === 205 && twice(lo('receipt:3')) && lo('receipt:3').delivered.receipt === 205 && twice(lo('notice:3')) && lo('notice:3').delivered.notice === 390, brief(['discovery:3', 'receipt:3', 'notice:3']));
check('T3 REAPPOINTMENT IS NOT BOUNDED AT THREE: the root replicates on every tick, so three lost are made good at 15 s in the first cycle. One root, gone at 200 s', once(lo('reappointment:3')) && lo('reappointment:3').delivered.reappointment === 15, brief(['reappointment:3']));
check('T4 SILENT LOSS IS ITS OWN CASE AND GIVES THE SAME ANSWERS HERE: a notice withheld every time while the sender is told each was taken loops as 4x does (roots at 0, 205, 410 s; the backup still holds its record at 600 s). One silent loss is recovered by the next notice at 190 s. So the notice is re-sent on a timer, not on the verdict of the one before',
  J(quiet.rootBornAtS) === '[0,205,410]' && quiet.bothGoneAtS === null && quiet.endB.tombs === 1 && quiet.frames.notice.withheld === quiet.frames.notice.sent && once(quiet1) && quiet1.delivered.notice === 190, J([quiet.rootBornAtS, quiet.frames.notice, quiet1.rootBornAtS, quiet1.delivered]));
const everyDel = [ALL, noDisc, noRcpt, noAppt, noNote, quiet, quiet1, alone, ...Object.values(lossy)];
check(`T5 THE SPECIFIC LIVE DELETION (must stay true under any fix): in all ${everyDel.length} deletion scenes, at every tick before both roles are gone, the record of the one killed message, not yet expired, is held by the root or by the backup. Counted by that record, not by any cache entry`,
  everyDel.length === 20 && everyDel.every((o) => o.deadGapTicks === 0 && o.tombKeys !== null && o.tombKeys.split(',').includes('exp')), J(everyDel.map((o) => o.deadGapTicks)));

// ── REVISION 2 (Aster 28cb2a70): a deletion the new root never held must not be dropped on that root's notice ──
const lateDel = (issuedAt) => async ({ B, topic, rOld }) => { await replicate({ am: B.am, self: B.self }, topic, rOld, { gen: gen(rOld, 1), issuedAt, dels: [{ del: true, msgId: 'new', killTs: T0 + 1, signer: null, seq: 2, publishTs: T0 }] }); };
const late170 = await scene('L170 a second deletion reaches the backup at 170 s, after its answer', { ...base(tk++), neighbors: false, inject: { atS: 170, fn: lateDel(T0 + 170_000) } });
const late30 = await scene('L30 a second deletion reaches the backup at 30 s, same appointment', { ...base(tk++), neighbors: false, inject: { atS: 30, fn: lateDel(T0 + 30_000) } });
const falseRcpt = await scene('FR every answer reported consumed and never delivered', { ...base(tk++), neighbors: false, without: 'receipt', silent: true });
check('G1 [A] A DELETION THE ROOT NEVER HELD IS NOT DROPPED ON ITS NOTICE: the backup answers with \'dead\', then receives a second deletion \'new\' at 170 s. The root that ends at 185 s held only \'dead\'. \'new\' is never without a holder: it stays at the backup when the first root ends, a SECOND root takes it, and it goes with that one. (\'dead\' ended with the first root, which held it: one record, one generation.)',
  late170.newSeen === true && late170.newAtRoot === true && (late170.newLostAtS === null || (late170.bothGoneAtS !== null && late170.newLostAtS >= late170.bothGoneAtS - 15)) && late170.rootBornAtS.length === 2 && late170.endB.held === false, J([late170.newAtRoot, late170.newLostAtS, late170.rootBornAtS, late170.bothGoneAtS, late170.endBtombs]));
check('G2 [A] THE SAME FOR A DELETION THAT ARRIVES EARLY, UNDER THE SAME APPOINTMENT: \'new\' reaches the backup at 30 s, after the root stopped asking. It is at a root before it is dropped anywhere',
  late30.newSeen === true && late30.newAtRoot === true && (late30.newLostAtS === null || (late30.bothGoneAtS !== null && late30.newLostAtS >= late30.bothGoneAtS - 15)), J([late30.newAtRoot, late30.newLostAtS, late30.rootBornAtS, late30.bothGoneAtS, late30.endBtombs]));
check('G3 [A] A FALSE RECEIPT MOVES NOTHING: every answer is reported consumed and none is delivered. The root never holds \'dead\', its notice covers nothing, and the backup keeps \'dead\' at every tick for ten minutes',
  falseRcpt.first.TholdsRecord === undefined && falseRcpt.deadGapTicks === 0 && falseRcpt.endB.tombs === 1, tail(falseRcpt));

// ── THE FIX (fix/obligation-loop): what must now END ──
const ends = (o) => o.rootBornAtS.length === 1 && o.bothGoneAtS !== null && o.bothGoneAtS <= 205 && o.endB.held === false && o.endT.held === false;
check('F1 THE PRODUCTION FORM ENDS: a root that knows no neighbour asks the standby that is subscribing to it, takes its deletion record, and ends the topic ONCE. One root in ten minutes, both roles gone by 205 s, and the record held by one of the two at every tick until then',
  ends(alone) && alone.frames.discovery.sent >= 1 && alone.first.TholdsRecord === 0 && alone.deadGapTicks === 0, tail(alone));
check('F2 A MISSED REAPPOINTMENT NO LONGER LOOPS: with every REPLICATE withheld, the backup has still handed its record to the root that asked for it, and obeys THAT root\'s notice. One root, both gone by 205 s, custody unbroken',
  ends(noAppt) && noAppt.first.TholdsRecord === 0 && noAppt.first.BbackupOfT === undefined && noAppt.deadGapTicks === 0, tail(noAppt));
check('F3 WHAT THE FIX DOES NOT END, each a frame lost EVERY time: discovery withheld, the answer withheld, the notice withheld (told or silent). The backup has handed nothing over, or was never told, and keeps its record and its obligation. These loop as before and are bounded only by the deletion record\'s own expiry',
  [noDisc, noRcpt, noNote, quiet].every((o) => loops(o) && o.deadGapTicks === 0), J([noDisc, noRcpt, noNote, quiet].map((o) => [o.rootBornAtS, o.endB.tombs])));
check('F4 A BODY IS STILL NOT GIVEN UP: the signed-body control is unchanged by the fix. One root, both alive at 600 s, the body held by both', S.rootBornAtS.length === 1 && S.endT.cache === 1 && S.endB.cache === 1 && S.bothGoneAtS === null, tail(S));
console.log(`\nprobe_renewal_stages: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
