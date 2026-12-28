#!/usr/bin/env node
// =====================================================================
// fence_obligation_handover.mjs — the hand-over of a deletion-only obligation is to ONE generation, for the records it lists.
// (Aster b126d662, 28cb2a70; Orion 7fc8d456.) One manager, the backup, on the lifetime fixture: every route is consumed.
// Run: TOPIC_LIFETIME=1 node test/fence_obligation_handover.mjs
// =====================================================================
import { manager, seed, sub, replicate, terminated, deliver, gen, idHex, lc, TP, NODE, SELF, T0, MIN, T } from './lib/lifetimeFixture.mjs';
import { DROP_MS, TTL_MS, TERMINATE_COVERS_MAX } from '../src/pubsub/constants.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { const b = !!ok; console.log(`  ${b ? '✓' : '✗'} ${label}${b ? '' : ' ' + String(extra)}`); b ? passed++ : failed++; };
const A = NODE(1), H = NODE(3), del = (id, killTs = T0) => ({ del: true, msgId: id, killTs, signer: null, seq: 1, publishTs: T0 });
const settle = async (ctx) => { for (let i = 0; i < 4; i++) { await new Promise((r) => setImmediate(r)); await ctx.am._ingestIdle(); } };
const answered = async (ctx, topic, epoch) => { ctx.am._syncAnswerPull({ topicId: idHex(topic), sinceHw: 0, parentId: idHex(H), gen: gen(H, epoch) }); await settle(ctx); };
const notice = (ctx, topic, epoch, covers) => ctx.am._onTopicTerminated({ topicId: idHex(topic), from: idHex(H), gen: gen(H, epoch), ...(covers ? { covers } : {}) }, { targetId: ctx.self, isTerminal: true, hopCount: 1, fromId: idHex(H) });
const held = (ctx, topic, id) => ctx.role(topic)?.tombstones.has(id) === true;
console.log('fence_obligation_handover: one generation, and only the records it lists');

{ // 1 the epoch (kills "any generation of the same root")
  const ctx = manager(); const t = TP(41);
  await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('dead')] });
  await answered(ctx, t, 7);
  const before = held(ctx, t, 'dead'); await notice(ctx, t, 8, [['dead', T0]]); const after8 = held(ctx, t, 'dead'), still = ctx.role(t)?.backupOf != null;
  await notice(ctx, t, 7, [['dead', T0]]); const after7 = held(ctx, t, 'dead');
  check('1 THE GENERATION THAT TOOK THE ANSWER, AND NO OTHER: the backup answered H at epoch 7. A notice from H at epoch 8, which never asked, is ignored: the record is held and the appointment stands. The notice from H at epoch 7 ends it', before === true && after8 === true && still === true && after7 === false, JSON.stringify({ before, after8, still, after7 }));
}
{ // 2 coverage is by record
  const ctx = manager(); const t = TP(42);
  await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('dead')] });
  await answered(ctx, t, 3);
  await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0 + 1000, dels: [del('dead'), del('new', T0 + 1)] });
  await notice(ctx, t, 3, [['dead', T0]]);
  const r = ctx.role(t);
  check('2 A NOTICE ENDS ONLY WHAT IT LISTS: the backup answered with \'dead\', then received \'new\'. The root\'s notice lists \'dead\'. \'dead\' goes; \'new\' stays, with the appointment; and the hand-over mark is cleared, so the next root has to ask again', held(ctx, t, 'dead') === false && held(ctx, t, 'new') === true && r?.backupOf != null && !r.handedTo, JSON.stringify({ dead: held(ctx, t, 'dead'), new: held(ctx, t, 'new'), backupOf: !!r?.backupOf, handedTo: r?.handedTo ?? null }));
  await notice(ctx, t, 3, [['new', T0 + 1]]);
  check('2b THE SAME GENERATION CANNOT COME BACK FOR THE REST WITHOUT ASKING: with the mark cleared, a second notice from it listing \'new\' is ignored', held(ctx, t, 'new') === true, '');
}
{ // 3 no list, an empty list, an older kill time
  const mk = async (k) => { const ctx = manager(); const t = TP(k); await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('dead', T0 + 50)] }); await answered(ctx, t, 2); return { ctx, t }; };
  const a = await mk(43); await notice(a.ctx, a.t, 2, undefined);
  const b = await mk(44); await notice(b.ctx, b.t, 2, []);
  const c = await mk(45); await notice(c.ctx, c.t, 2, [['dead', T0 + 49]]);
  const d = await mk(46); await notice(d.ctx, d.t, 2, [['dead', T0 + 50]]);
  check('3 COVERAGE IS POSITIVE AND NOT OLDER THAN WHAT IS HELD: a notice that lists nothing (an older kernel\'s), one with an empty list (a root that installed nothing), and one that lists the record with an EARLIER kill time each leave the record at the backup. The same record with the same kill time ends it', held(a.ctx, a.t, 'dead') && held(b.ctx, b.t, 'dead') && held(c.ctx, c.t, 'dead') && !held(d.ctx, d.t, 'dead'), JSON.stringify([held(a.ctx, a.t, 'dead'), held(b.ctx, b.t, 'dead'), held(c.ctx, c.t, 'dead'), held(d.ctx, d.t, 'dead')]));
}
{ // 4 shared custody (Aster bcd7513f case 1): a record the live reader also owns is not the heir's to end
  const R = NODE(5), body = (id) => ({ msgId: id, publishTs: T0, json: '{}', seq: 2 });
  const key = (n, e, duty = 'attach') => `${duty}|${lc(idHex(n))}:${e}`;
  // 4a the SAME deletion K through both duties
  const ctx = manager(); const t = TP(47);
  await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('k')] });
  ctx.am.pubsubSubscribe(t);
  await deliver(ctx, t, R, { gen: gen(R, 1), msgs: [del('k')] });
  const two = ctx.role(t).tombstones.get('k')?.owners?.size === 2;
  await answered(ctx, t, 7); await notice(ctx, t, 7, [['k', T0]]);
  await deliver(ctx, t, R, { msgs: [body('k')], gen: gen(R, 1), authorized: false });
  const ra = ctx.role(t), own = ra?.tombstones.get('k')?.owners;
  check('4a ONE DELETION, TWO OWNERS, AND THE HEIR ENDS ONLY THE APPOINTMENT\'S SHARE: the backup of A/1 also reads from R/1 and holds K through both. H/7 took its answer and lists K. The appointment ends; the reader stays; K STAYS, owned by the reader alone; and the body arriving late from R is still suppressed',
    two && ctx.am.mySubscriptions.has(t) && held(ctx, t, 'k') && own?.size === 1 && own.has(key(R, 1)) && ra.backupOf === null && !ra.cacheIds.has('k') && ra.cache.length === 0, JSON.stringify({ two, reader: ctx.am.mySubscriptions.has(t), k: held(ctx, t, 'k'), owners: own ? [...own].map((x) => x.slice(-8)) : null, backupOf: ra?.backupOf ? 'set' : null, cache: ra?.cache.length }));
  // 4b separate records: one the appointment's, one the reader's. The heir lists both.
  const c2 = manager(); const t2 = TP(48);
  await replicate(c2, t2, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('ka')] });
  c2.am.pubsubSubscribe(t2);
  await deliver(c2, t2, R, { gen: gen(R, 1), msgs: [del('kr')] });
  await answered(c2, t2, 7); await notice(c2, t2, 7, [['ka', T0], ['kr', T0]]);
  await deliver(c2, t2, R, { msgs: [body('kr')], gen: gen(R, 1), authorized: false });
  const rb = c2.role(t2);
  check('4b A RECORD ONLY THE READER OWNS IS NOT TOUCHED, LISTED OR NOT: the appointment\'s record goes with the appointment; the reader\'s record stays and still suppresses its body',
    held(c2, t2, 'ka') === false && held(c2, t2, 'kr') === true && rb.backupOf === null && c2.am.mySubscriptions.has(t2) && !rb.cacheIds.has('kr'), JSON.stringify({ ka: held(c2, t2, 'ka'), kr: held(c2, t2, 'kr'), backupOf: rb?.backupOf ? 'set' : null, body: rb?.cacheIds.has('kr') }));
  // 4d the reader's own record is NOT listed: it is no part of the appointment's count, so the appointment still ends
  const c4 = manager(); const t4 = TP(56);
  await replicate(c4, t4, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('ka')] });
  c4.am.pubsubSubscribe(t4);
  await deliver(c4, t4, R, { gen: gen(R, 1), msgs: [del('kr')] });
  await answered(c4, t4, 7); await notice(c4, t4, 7, [['ka', T0]]);
  check('4d THE READER\'S RECORD DOES NOT HOLD THE APPOINTMENT OPEN: the heir lists the appointment\'s one record and not the reader\'s. The appointment ends; the reader and its record stay',
    held(c4, t4, 'ka') === false && held(c4, t4, 'kr') === true && c4.role(t4).backupOf === null && c4.am.mySubscriptions.has(t4), JSON.stringify({ ka: held(c4, t4, 'ka'), kr: held(c4, t4, 'kr'), backupOf: c4.role(t4)?.backupOf ? 'set' : null }));
  // 4e-4g THE SAME GENERATION ON BOTH DUTIES (Aster e10f68a7): the reader is attached to A/1, the generation that also appointed this backup.
  const attached = (c, t) => { const g = c.am._attachedGenOf(t); return !!g && g.root === lc(idHex(A)) && g.epoch === 1; };
  const e = manager(); const te = TP(57);
  await replicate(e, te, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('k')] });
  e.am.pubsubSubscribe(te);
  await deliver(e, te, A, { gen: gen(A, 1), msgs: [del('k')] });
  await answered(e, te, 7); await notice(e, te, 7, [['k', T0]]);
  await deliver(e, te, A, { msgs: [body('k')], gen: gen(A, 1), authorized: false });
  const re = e.role(te), eMid = { reader: e.am.mySubscriptions.has(te), att: attached(e, te), k: held(e, te, 'k'), body: re?.cacheIds.has('k') === true, backup: (re?.backupOf ?? null) !== null };
  await terminated(e, te, A, gen(A, 1));
  check('4e ONE GENERATION, TWO DUTIES, SHARED RECORD: the backup of A/1 also reads from A/1 and holds K through both. H/7 took its answer and lists K. The appointment ends; the reader stays attached to A/1; K STAYS for the attachment and the body arriving late from A/1 is still suppressed. When A/1 itself ends, the subscription ends and K goes',
    eMid.reader && eMid.att && eMid.k && !eMid.body && !eMid.backup && !e.am.mySubscriptions.has(te) && (e.role(te)?.tombstones.size ?? 0) === 0, JSON.stringify({ ...eMid, after: { reader: e.am.mySubscriptions.has(te), tombs: e.role(te)?.tombstones.size ?? 'role gone' } }));
  const f = manager(); const tf = TP(58);
  await replicate(f, tf, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('ka')] });
  f.am.pubsubSubscribe(tf);
  await deliver(f, tf, A, { gen: gen(A, 1), msgs: [del('kr')] });
  await answered(f, tf, 7); await notice(f, tf, 7, [['ka', T0], ['kr', T0]]);
  await deliver(f, tf, A, { msgs: [body('kr')], gen: gen(A, 1), authorized: false });
  const rf = f.role(tf);
  check('4f ONE GENERATION, A RECORD ONLY THE READER HOLDS: the appointment\'s own record goes with it; the record that came down the attachment from the same A/1 stays, listed or not, and still suppresses its body',
    held(f, tf, 'ka') === false && held(f, tf, 'kr') === true && rf.backupOf === null && attached(f, tf) && !rf.cacheIds.has('kr'), JSON.stringify({ ka: held(f, tf, 'ka'), kr: held(f, tf, 'kr'), backup: (rf?.backupOf ?? null) !== null, att: attached(f, tf), body: rf?.cacheIds.has('kr') }));
  const g7 = manager(); const tg = TP(59);
  await replicate(g7, tg, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('k'), del('late', T0 + 1)] });
  g7.am.pubsubSubscribe(tg);
  await deliver(g7, tg, A, { gen: gen(A, 1), msgs: [del('k')] });
  await answered(g7, tg, 7); await notice(g7, tg, 7, [['k', T0]]);
  await deliver(g7, tg, A, { msgs: [body('k')], gen: gen(A, 1), authorized: false });
  const rg = g7.role(tg), gMid = { k: held(g7, tg, 'k'), late: held(g7, tg, 'late'), backup: (rg?.backupOf ?? null) !== null, body: rg?.cacheIds.has('k') === true, att: attached(g7, tg) };
  await terminated(g7, tg, A, gen(A, 1));
  check('4g ONE GENERATION, PART COVERED: the heir lists K and not \'late\'. K stays for the attachment and its body stays suppressed; \'late\' stays with the appointment, which stands. When A/1 ends, both duties end and both records go',
    gMid.k && gMid.late && gMid.backup && !gMid.body && gMid.att && (g7.role(tg)?.tombstones.size ?? 0) === 0 && (g7.role(tg)?.backupOf ?? null) === null, JSON.stringify({ ...gMid, after: g7.role(tg)?.tombstones.size ?? 'role gone' }));
  // 4c partial coverage beside a shared record: the appointment keeps what was not listed, and its duty
  const c3 = manager(); const t3 = TP(49);
  await replicate(c3, t3, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('k'), del('late', T0 + 1)] });
  c3.am.pubsubSubscribe(t3);
  await deliver(c3, t3, R, { gen: gen(R, 1), msgs: [del('k')] });
  await answered(c3, t3, 7); await notice(c3, t3, 7, [['k', T0]]);
  const rc = c3.role(t3), ok = rc?.tombstones.get('k')?.owners;
  check('4c PART COVERED, PART NOT: the heir lists K and not \'late\'. K loses the appointment as an owner and stays for the reader; \'late\' stays with the appointment, and the appointment and its duty stand',
    held(c3, t3, 'k') && ok?.size === 1 && ok.has(key(R, 1)) && held(c3, t3, 'late') && rc.backupOf !== null && rc.tombstones.get('late')?.owners?.has(key(A, 1, 'backup')) === true, JSON.stringify({ k: held(c3, t3, 'k'), owners: ok ? [...ok].map((x) => x.slice(-8)) : null, late: held(c3, t3, 'late'), backupOf: rc?.backupOf ? 'set' : null }));
}
{ // 5 a spent mark is not rearmed by an answer that began before it was spent (Aster bcd7513f case 2)
  // hold(ctx) makes the NEXT replay-up wait; the returned function lets it finish as consumed
  const hold = (ctx) => { const orig = ctx.am._emitReplayUp; let go; const p = new Promise((r) => { go = r; }); ctx.am._emitReplayUp = function () { ctx.am._emitReplayUp = orig; return p; }; return async () => { go({ consumed: true }); await settle(ctx); }; };
  const mk = async (k) => { const ctx = manager(); const t = TP(k); await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('dead')] }); await answered(ctx, t, 7); return { ctx, t }; };
  // 5a spent by a notice that listed nothing
  const a = await mk(50); const armed = a.ctx.role(a.t).handedTo?.epoch === 7;
  const finishA = hold(a.ctx); await answered(a.ctx, a.t, 7);
  await notice(a.ctx, a.t, 7, []); const spent = a.ctx.role(a.t).handedTo === null;
  await finishA(); const rearmed = a.ctx.role(a.t).handedTo !== null;
  await notice(a.ctx, a.t, 7, [['dead', T0]]);
  check('5a AN ANSWER THAT BEGAN BEFORE THE MARK WAS SPENT CANNOT SET IT AGAIN: the backup answered H/7, began a second answer that was held, and H/7\'s notice listing nothing spent the mark. The held answer then completes. The mark stays spent, and a second notice listing the record does not end it: H/7 has not asked since',
    armed && spent && rearmed === false && held(a.ctx, a.t, 'dead') === true && a.ctx.role(a.t).backupOf !== null, JSON.stringify({ armed, spent, rearmed, dead: held(a.ctx, a.t, 'dead') }));
  // 5b spent by a new appointment
  const b = await mk(51); const finishB = hold(b.ctx); await answered(b.ctx, b.t, 7);
  await replicate(b.ctx, b.t, A, { gen: gen(A, 2), issuedAt: T0 + 1000, dels: [del('dead')] });
  await finishB(); const rearmedB = (b.ctx.role(b.t)?.handedTo ?? null) !== null;
  await notice(b.ctx, b.t, 7, [['dead', T0]]);
  check('5b NOR ACROSS A NEW APPOINTMENT: with the old answer held, A appoints the backup again at epoch 2. The old answer completes and records nothing; H/7\'s covering notice does not retire the appointment by A/2',
    rearmedB === false && held(b.ctx, b.t, 'dead') === true && b.ctx.role(b.t)?.standbyGen?.epoch === 2 && (b.ctx.role(b.t)?.backupOf ?? null) !== null, JSON.stringify({ rearmedB, dead: held(b.ctx, b.t, 'dead'), epoch: b.ctx.role(b.t)?.standbyGen?.epoch }));
  // 5c a NEW pull after the spend may arm it again
  const c = await mk(52); const finishC = hold(c.ctx); await answered(c.ctx, c.t, 7);
  await notice(c.ctx, c.t, 7, []); await finishC();
  await answered(c.ctx, c.t, 7); const again = c.ctx.role(c.t).handedTo?.epoch === 7;
  await notice(c.ctx, c.t, 7, [['dead', T0]]);
  check('5c A PULL MADE AFTER THE SPEND DOES ARM IT: H/7 asks again, the whole answer is taken, the mark is set, and its covering notice ends the record', again && held(c.ctx, c.t, 'dead') === false, JSON.stringify({ again, dead: held(c.ctx, c.t, 'dead') }));
}
{ // 6 overlapping answers (Aster 1f121db7): a late OLD answer never overwrites a newer valid mark
  const H2 = NODE(7);
  const ctx = manager(); const t = TP(53);
  await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('dead')] });
  const orig = ctx.am._emitReplayUp; let go; const p = new Promise((r) => { go = r; }); ctx.am._emitReplayUp = function () { ctx.am._emitReplayUp = orig; return p; };
  await answered(ctx, t, 7);                                                                                   // the OLDER answer, to H/7, held
  ctx.am._syncAnswerPull({ topicId: idHex(t), sinceHw: 0, parentId: idHex(H2), gen: gen(H2, 9) }); await settle(ctx);   // the NEWER answer, to H2/9, taken
  const newer = ctx.role(t).handedTo?.root === lc(idHex(H2)) && ctx.role(t).handedTo?.epoch === 9;
  go({ consumed: true }); await settle(ctx);
  const stands = ctx.role(t).handedTo?.root === lc(idHex(H2)) && ctx.role(t).handedTo?.epoch === 9;
  await notice(ctx, t, 7, [['dead', T0]]); const afterOld = held(ctx, t, 'dead');
  await ctx.am._onTopicTerminated({ topicId: idHex(t), from: idHex(H2), gen: gen(H2, 9), covers: [['dead', T0]] }, { targetId: ctx.self, isTerminal: true, hopCount: 1, fromId: idHex(H2) });
  check('6 TWO ANSWERS ON THEIR WAY AT ONCE: the answer to H/7 began first and is held; the answer to H2/9 began later and was taken, so the mark names H2/9. When the older answer completes the mark STILL names H2/9. H/7\'s covering notice ends nothing; H2/9\'s ends the record',
    newer && stands && afterOld === true && held(ctx, t, 'dead') === false, JSON.stringify({ newer, stands, afterOld, dead: held(ctx, t, 'dead') }));
}
{ // 7 one record more than a notice lists (Orion c3177e3b, Aster 1f121db7): the cap is 256 and the 257th waits for the next root
  const N = TERMINATE_COVERS_MAX + 1, ids = Array.from({ length: N }, (_, i) => 'k' + String(i).padStart(4, '0'));
  // the ROOT side: an empty root holding 257 records lists 256 of them and no more
  const rx = manager(); const tr = TP(54), B = NODE(8);
  const rrole = seed(rx, tr); for (const id of ids) rrole.tombstones.set(id, { exp: T0 + TTL_MS, killTs: T0, signer: null, seq: 1 });
  rrole.replicas.set(lc(idHex(B)), { at: T0, via: 'consumed' });
  for (let at = T0; at <= T0 + DROP_MS + 2 * MIN && rx.sent(T.TOPIC_TERMINATED).length === 0; at += MIN) { await sub(rx, tr, B, { standby: true, gen: gen(SELF) }); await rx.tick(at); }
  const listed = rx.sent(T.TOPIC_TERMINATED)[0]?.payload.covers ?? null;
  // the BACKUP side: it holds all 257, the heir lists the 256 it carried
  const ctx = manager(); const t = TP(55);
  await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0, dels: ids.map((id) => del(id)) });
  await answered(ctx, t, 7);
  await notice(ctx, t, 7, (listed ?? []).map(([id, k]) => [id, k]));
  const left = [...ctx.role(t).tombstones.keys()], stands = ctx.role(t).backupOf !== null, spent = ctx.role(t).handedTo === null;
  await answered(ctx, t, 8); await notice(ctx, t, 8, left.map((id) => [id, T0]));
  check(`7 THE ${N}TH RECORD WAITS FOR THE NEXT ROOT: an empty root holding ${N} records lists ${TERMINATE_COVERS_MAX} in its notice (the cap is 256). The backup that handed it all ${N} ends those ${TERMINATE_COVERS_MAX} and KEEPS ONE, with its appointment, mark spent. The next root asks, lists that one, and the obligation ends`,
    TERMINATE_COVERS_MAX === 256 && Array.isArray(listed) && listed.length === TERMINATE_COVERS_MAX && left.length === 1 && !listed.some(([id]) => id === left[0]) && stands && spent && (ctx.role(t)?.tombstones.size ?? 0) === 0 && (ctx.role(t)?.backupOf ?? null) === null, JSON.stringify({ cap: TERMINATE_COVERS_MAX, listed: listed?.length, left: left.length, stands, spent, after: ctx.role(t)?.tombstones.size ?? 'role gone' }));
}
{ // 8 across a renewal (revision 5; Aster 41100146): the appointment is one duty, and a newer grant does not end what an older one delivered
  const bkey = (n, e) => `backup|${lc(idHex(n))}:${e}`, owners = (ctx, t, id) => [...(ctx.role(t)?.tombstones.get(id)?.owners ?? [])];
  // 8a K at A/1, then N ALONE at A/2 (the comparison: N alone at A/1). H/7 took the answer and lists only N.
  const run8a = async (k, second) => { const ctx = manager(); const t = TP(k);
    await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('K')] });
    await replicate(ctx, t, A, { gen: gen(A, second), issuedAt: T0 + 1000, dels: [del('N', T0 + 1)] });
    const own = owners(ctx, t, 'K'); await answered(ctx, t, 7); await notice(ctx, t, 7, [['N', T0 + 1]]);
    const mid = { K: held(ctx, t, 'K'), N: held(ctx, t, 'N'), stands: (ctx.role(t)?.backupOf ?? null) !== null, own };
    await answered(ctx, t, 8); await notice(ctx, t, 8, [['K', T0]]);
    return { ...mid, endK: held(ctx, t, 'K'), endRole: ctx.held(t), carried: ctx.log('obligation-carried').length }; };
  const cross = await run8a(60, 2), same = await run8a(61, 1);
  check('8a A RECORD OF THE EARLIER GENERATION IS STILL OWED AFTER THE RENEWAL: A/1 granted K; A/2 renewed the appointment and sent N alone. K\'s one backup owner is now A/2. H/7 took the answer and lists only N: N goes, K STAYS, and the appointment stands. The next root, H/8, asks, lists K, and only then does K go and the role with it. With both grants at A/1 the result is the same',
    cross.K === true && cross.N === false && cross.stands === true && cross.own.length === 1 && cross.own[0] === bkey(A, 2) && cross.endK === false && cross.endRole === false && cross.carried === 1
      && same.K === true && same.N === false && same.stands === true && same.own.length === 1 && same.own[0] === bkey(A, 1) && same.endK === false && same.endRole === false && same.carried === 0, JSON.stringify({ cross: { ...cross, own: cross.own.map((x) => x.slice(-6)) }, same: { ...same, own: same.own.map((x) => x.slice(-6)) } }));
  // 8b her second form: 257 records at A/1, A/2 refreshes 256 of them; the heir lists those 256
  const N8 = TERMINATE_COVERS_MAX + 1, ids8 = Array.from({ length: N8 }, (_, i) => 'q' + String(i).padStart(4, '0'));
  const b = manager(); const tb = TP(62);
  for (let i = 0; i < N8; i += 50) await replicate(b, tb, A, { gen: gen(A, 1), issuedAt: T0, dels: ids8.slice(i, i + 50).map((id) => del(id)) });
  for (let i = 0; i < N8 - 1; i += 50) await replicate(b, tb, A, { gen: gen(A, 2), issuedAt: T0 + 1, dels: ids8.slice(i, Math.min(i + 50, N8 - 1)).map((id) => del(id)) });
  const oneKey = ids8.every((id) => { const o = owners(b, tb, id); return o.length === 1 && o[0] === bkey(A, 2); });
  await answered(b, tb, 7); await notice(b, tb, 7, ids8.slice(0, N8 - 1).map((id) => [id, T0]));
  const left8 = [...(b.role(tb)?.tombstones.keys() ?? [])], stands8 = (b.role(tb)?.backupOf ?? null) !== null;
  await answered(b, tb, 8); await notice(b, tb, 8, [[ids8[N8 - 1], T0]]);
  check(`8b ${N8} AT ONE EPOCH, ${N8 - 1} REFRESHED AT THE NEXT: after the renewal every record has ONE backup owner, A/2, the unrefreshed one included. The heir lists the ${N8 - 1} refreshed records: they go, the ${N8}th STAYS with the appointment. The notice from the next root that names it ends it, and the role`,
    oneKey && left8.length === 1 && left8[0] === ids8[N8 - 1] && stands8 && !b.held(tb), JSON.stringify({ oneKey, left: left8.length, first: left8[0] ?? null, stands8, roleAfter: b.held(tb) }));
  // 8c the attachment's share is not carried and not ended: the backup also reads from R/1 and holds K through both
  const R = NODE(5), body = (id) => ({ msgId: id, publishTs: T0, json: '{}', seq: 2 });
  const c = manager(); const tc = TP(63);
  await replicate(c, tc, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('K')] });
  c.am.pubsubSubscribe(tc); await deliver(c, tc, R, { gen: gen(R, 1), msgs: [del('K')] });
  await replicate(c, tc, A, { gen: gen(A, 2), issuedAt: T0 + 1000, dels: [del('N', T0 + 1)] });
  const ownC = owners(c, tc, 'K').sort();
  await answered(c, tc, 7); await notice(c, tc, 7, [['K', T0], ['N', T0 + 1]]);
  await deliver(c, tc, R, { msgs: [body('K')], gen: gen(R, 1), authorized: false });
  const rc8 = c.role(tc), ownAfter = owners(c, tc, 'K');
  check('8c THE READER\'S SHARE IS NOT CARRIED AND NOT ENDED: K is held through the appointment by A/1 and through the attachment to R/1. After A/2\'s renewal K has two owners, the attachment to R/1 unchanged and the backup of A/2. The heir lists K and N: the appointment ends, K STAYS for the reader alone, and its body arriving late is still suppressed',
    ownC.length === 2 && ownC.includes(`attach|${lc(idHex(R))}:1`) && ownC.includes(bkey(A, 2)) && rc8.backupOf === null && held(c, tc, 'K') && ownAfter.length === 1 && ownAfter[0] === `attach|${lc(idHex(R))}:1` && !held(c, tc, 'N') && c.am.mySubscriptions.has(tc) && !rc8.cacheIds.has('K'), JSON.stringify({ ownC: ownC.map((x) => x.slice(0, 7) + x.slice(-6)), backupOf: rc8.backupOf ? 'set' : null, K: held(c, tc, 'K'), ownAfter: ownAfter.map((x) => x.slice(0, 7) + x.slice(-6)), N: held(c, tc, 'N'), body: rc8.cacheIds.has('K') }));
  // 8d forward only: a late grant of A/1 after A/2 is refused and moves nothing back
  const d = manager(); const td = TP(64);
  await replicate(d, td, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('K')] });
  await replicate(d, td, A, { gen: gen(A, 2), issuedAt: T0 + 1000, dels: [del('N', T0 + 1)] });
  await replicate(d, td, A, { gen: gen(A, 1), issuedAt: T0 + 2000, dels: [del('late', T0 + 2)] });
  check('8d A LATE GRANT OF THE EARLIER GENERATION MOVES NOTHING BACK: after A/2, a grant naming A/1 is refused as obsolete; K and N stay owned by the backup of A/2, the record it carried is not installed, and the appointment still names A/2',
    d.log('grant-refused').some((r) => r.ctx?.why === 'obsolete-generation') && owners(d, td, 'K')[0] === bkey(A, 2) && owners(d, td, 'N')[0] === bkey(A, 2) && !held(d, td, 'late') && d.role(td).standbyGen?.epoch === 2 && d.log('obligation-carried').length === 1, JSON.stringify({ refused: d.log('grant-refused').map((r) => r.ctx?.why), K: owners(d, td, 'K').map((x) => x.slice(-6)), late: held(d, td, 'late'), epoch: d.role(td).standbyGen?.epoch }));
}
{ // 9 the reader's UNVERSIONED share (revision 6; Aster c1f576e9): a deletion delivered through an attachment that names no generation is that attachment's
  const R = NODE(5), body = (id) => ({ msgId: id, publishTs: T0, json: '{}', seq: 2 }), UN = 'attach|unversioned', bkey = (n, e) => `backup|${lc(idHex(n))}:${e}`;
  const owners = (ctx, t, id) => [...(ctx.role(t)?.tombstones.get(id)?.owners ?? [])].sort();
  // A/1 grants N; the node subscribes; R delivers K's deletion naming NO generation; a grant lists K and N; the appointment ends; a late body of K arrives from R
  const run9 = async (k, { order = 'reader-first', second = 2, end = 'heir', grantsK = true } = {}) => { const ctx = manager(); const t = TP(k);
    await replicate(ctx, t, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('N')] });
    ctx.am.pubsubSubscribe(t);
    const rd = () => deliver(ctx, t, R, { msgs: [del('K')] }), gr = () => replicate(ctx, t, A, { gen: gen(A, second), issuedAt: T0 + 1000, dels: grantsK ? [del('K'), del('N')] : [del('N')] });
    if (order === 'reader-first') { await rd(); await gr(); } else { await gr(); await rd(); }
    const before = owners(ctx, t, 'K'), namesGen = ctx.role(t)?.tombstones.get('K')?.gen ?? null;
    if (end === 'heir') { await answered(ctx, t, 7); await notice(ctx, t, 7, [['K', T0], ['N', T0]]); } else await terminated(ctx, t, A, gen(A, second));
    const mid = { before, namesGen, K: held(ctx, t, 'K'), own: owners(ctx, t, 'K'), N: held(ctx, t, 'N'), reader: ctx.am.mySubscriptions.has(t), backup: (ctx.role(t)?.backupOf ?? null) !== null };
    await deliver(ctx, t, R, { msgs: [body('K')], authorized: false });
    mid.body = ctx.role(t)?.cacheIds.has('K') === true;
    // the owning attachment ends: R, the upstream this reader is pinned to, ends its generation
    ctx.am._upstream.set(t, [lc(idHex(R))]); await terminated(ctx, t, R, gen(R, 1));
    return { ...mid, after: { reader: ctx.am.mySubscriptions.has(t), tombs: ctx.role(t)?.tombstones.size ?? 0 } }; };
  const both = (x, e) => x.before.length === 2 && x.before.includes(UN) && x.before.includes(bkey(A, e));
  const kept = (x) => x.K === true && x.own.length === 1 && x.own[0] === UN && x.N === false && x.reader === true && x.backup === false && x.body === false && x.after.reader === false && x.after.tombs === 0;
  const hers = await run9(65), grantFirst = await run9(66, { order: 'grant-first' }), sameEpoch = await run9(67, { second: 1 }), direct = await run9(68, { end: 'direct' }), directGrantFirst = await run9(69, { order: 'grant-first', end: 'direct' });
  check('9a A DELETION THE READER RECEIVED WITHOUT A GENERATION IS THE READER\'S, WHATEVER THE BACKUP LATER LEARNS: the backup of A/1 also reads from R, whose DELIVER of K\'s deletion names no generation. A grant from A/2 then lists K and N. K has TWO owners, the unversioned attachment and the backup of A/2. H/7 takes the answer and lists both: N goes, the appointment ends, K STAYS for the reader alone, and a late body of K from R is suppressed. When R ends, the subscription ends and K goes with it. The same with the grant arriving before the reader\'s copy',
    both(hers, 2) && kept(hers) && both(grantFirst, 2) && kept(grantFirst), JSON.stringify({ hers, grantFirst }));
  check('9b THE SAME UNDER A SAME-EPOCH RENEWAL AND UNDER A DIRECT END: with the second grant at A/1, and with A/2 itself ending the topic in place of an heir, in either arrival order, K stays for the reader, its late body is suppressed, and K goes when the attachment ends',
    both(sameEpoch, 1) && kept(sameEpoch) && both(direct, 2) && kept(direct) && both(directGrantFirst, 2) && kept(directGrantFirst), JSON.stringify({ sameEpoch, direct, directGrantFirst }));
  const readerOnly = await run9(70, { grantsK: false });
  check('9c A RECORD ONLY THE READER HOLDS IS UNTOUCHED BY THE APPOINTMENT\'S END, AND NOTHING IS RELABELLED: when the grants never list K, K has one owner, the unversioned attachment, before and after the heir\'s notice (which lists K all the same); it names no generation; it goes when the attachment ends',
    readerOnly.before.length === 1 && readerOnly.before[0] === UN && readerOnly.namesGen === null && readerOnly.K === true && readerOnly.own.length === 1 && readerOnly.own[0] === UN && readerOnly.body === false && readerOnly.after.tombs === 0, JSON.stringify(readerOnly));
  // 9e the attachment ends while the APPOINTMENT stands: only the reader's share goes
  const e9 = manager(); const te = TP(72);
  await replicate(e9, te, A, { gen: gen(A, 1), issuedAt: T0, dels: [del('N')] });
  e9.am.pubsubSubscribe(te); await deliver(e9, te, R, { msgs: [del('K')] }); await replicate(e9, te, A, { gen: gen(A, 1), issuedAt: T0 + 1000, dels: [del('K2')] }); await deliver(e9, te, R, { msgs: [del('K2')] });
  const k2 = owners(e9, te, 'K2');
  e9.am._upstream.set(te, [lc(idHex(R))]); await terminated(e9, te, R, gen(R, 1));
  check('9e WHEN THE ATTACHMENT ENDS AND THE APPOINTMENT STANDS, ONLY THE READER\'S SHARE GOES: the backup of A/1 holds N for the appointment, K for the unversioned attachment alone, and K2 for both. R ends. K goes; K2 stays, owned by the backup alone; N stays; the appointment stands and the subscription has ended',
    k2.length === 2 && held(e9, te, 'K') === false && held(e9, te, 'K2') === true && owners(e9, te, 'K2').length === 1 && owners(e9, te, 'K2')[0] === bkey(A, 1) && held(e9, te, 'N') === true && (e9.role(te)?.backupOf ?? null) !== null && !e9.am.mySubscriptions.has(te),
    JSON.stringify({ k2, K: held(e9, te, 'K'), K2: owners(e9, te, 'K2').map((x) => x.slice(0, 7) + x.slice(-6)), N: held(e9, te, 'N'), backup: (e9.role(te)?.backupOf ?? null) !== null, reader: e9.am.mySubscriptions.has(te) }));
  // 9d the root is attached to nothing: a deletion a ROOT applies from an unversioned DELIVER gets no attachment share
  const rx = manager(); const tr = TP(71); seed(rx, tr); await deliver(rx, tr, R, { msgs: [del('K')] });
  check('9d A ROOT RECORDS NO ATTACHMENT SHARE: a root that applies an unversioned deletion keeps it untagged, as before', held(rx, tr, 'K') === true && owners(rx, tr, 'K').length === 0, JSON.stringify(owners(rx, tr, 'K')));
}
console.log(`\nfence_obligation_handover: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
