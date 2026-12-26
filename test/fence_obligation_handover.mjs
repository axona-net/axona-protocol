#!/usr/bin/env node
// =====================================================================
// fence_obligation_handover.mjs — the hand-over of a deletion-only obligation is to ONE generation, for the records it lists.
// (Aster b126d662, 28cb2a70; Orion 7fc8d456.) One manager, the backup, on the lifetime fixture: every route is consumed.
// Run: TOPIC_LIFETIME=1 node test/fence_obligation_handover.mjs
// =====================================================================
import { manager, replicate, terminated, gen, idHex, TP, NODE, T0 } from './lib/lifetimeFixture.mjs';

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
console.log(`\nfence_obligation_handover: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
