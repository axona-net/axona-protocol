#!/usr/bin/env node
// =====================================================================
// probe_renewal_after_termination.mjs — WHO KEEPS SUBSCRIBING TO A TOPIC
// WHOSE ROOT HAS GONE, AND WHAT THE TERMINAL NODE DOES WITH IT.
// A PROBE, not a fence: it asserts only what it states, prints what it
// observes, and is NOT registered. v4.175.0, topic lifetime armed.
//
// Production, 2026-12-24: one relay rooted 218 topics, found each empty,
// terminated each, and refused 13,410 SUBs from nineteen relays, about every
// 180 s. Two readings of the SUBs: relays that missed a notice, or relays
// doing what topicLifetime.js 4.4(1) obliges them to do. This probe runs
// each side alone, on the lifetime fixture, with a manual clock.
//
// SIDE A, the RENEWING PEER (a backup whose root has gone):
//   A1 holds a TOMBSTONE only   A2 holds a BODY   A3 holds NOTHING
//   For each: does the appointment lapse; does it keep sending SUBs; what
//   does it do with a termination notice from a NEW root's generation.
// SIDE B, the TERMINAL NODE (closest to the topic, no role):
//   a standby SUB arrives; then SUBs keep arriving on a 5 s cadence.
//   How many roots are born in ten minutes, how many SUBs are refused,
//   and is a re-binding DELIVER sent before the refusal.
// Run: TOPIC_LIFETIME=1 node test/probe_renewal_after_termination.mjs
// =====================================================================
import { manager, sub, replicate, terminated, gen, idHex, lc, TP, NODE, SELF, T0 } from './lib/lifetimeFixture.mjs';
import { DROP_MS, STANDBY_LEASE_MS, RENEW_FAST_MS } from '../src/pubsub/constants.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { const b = !!ok; console.log(`  ${b ? '✓' : '✗'} ${label}${b ? '' : ' ' + String(extra)}`); b ? passed++ : failed++; };
const TICK = 5_000, R_OLD = NODE(1), T_NEW = NODE(9), B1 = NODE(2);
const subsFor = (ctx, t) => ctx.sent('pubsub:sub', (r) => r.payload?.topicId === idHex(t));
console.log(`probe_renewal_after_termination (v4.175.0; DROP_MS ${DROP_MS}, STANDBY_LEASE_MS ${STANDBY_LEASE_MS}, RENEW_FAST_MS ${RENEW_FAST_MS})`);

// ── SIDE A ──────────────────────────────────────────────────────────────
async function sideA(name, topic, { tomb = false, body = false }) {
  const ctx = manager();
  const dels = tomb ? [{ del: true, msgId: 'dead', killTs: T0, signer: null, seq: 1, publishTs: T0 }] : [];
  await replicate(ctx, topic, R_OLD, { gen: gen(R_OLD, 1), issuedAt: T0, dels });
  const role = ctx.role(topic);
  // a body, placed as fence_topic_terminated places one (an unsigned body sent through REPLICATE is not stored)
  if (body) { role.cache.push({ msgId: 'b1', publishTs: T0, json: '{}', bytes: 80 }); role.cacheIds.add('b1'); }
  const start = { backupOf: role?.backupOf, cache: role?.cache.length, tombs: role?.tombstones.size, standbyGen: role?.standbyGen };
  // the root has gone: no further REPLICATE. Tick past the lease.
  let at = T0;
  for (; at <= T0 + STANDBY_LEASE_MS + 4 * TICK; at += TICK) await ctx.tick(at);
  const afterLease = { held: ctx.held(topic), backupOf: ctx.role(topic)?.backupOf ?? null, lapsed: ctx.log('standby-lapsed').length, subs: subsFor(ctx, topic).length, isRoot: ctx.role(topic)?.isRoot ?? null };
  // a NEW terminal root terminates ITS generation and says so
  const n0 = ctx.log('terminated-ignored').length;
  await terminated(ctx, topic, T_NEW, gen(T_NEW, 1));
  const ign = ctx.log('terminated-ignored').slice(n0).map((r) => r.ctx.why);
  const s0 = subsFor(ctx, topic).length;
  for (let end = at + 2 * DROP_MS; at <= end; at += TICK) await ctx.tick(at);
  const later = { held: ctx.held(topic), backupOf: ctx.role(topic)?.backupOf ?? null, subsAfterNotice: subsFor(ctx, topic).length - s0, isRoot: ctx.role(topic)?.isRoot ?? null, lapsed: ctx.log('standby-lapsed').length };
  const lastSub = subsFor(ctx, topic).at(-1)?.payload;
  console.log(`     ${name}: start ${JSON.stringify(start)}`);
  console.log(`     ${name}: after the lease with no REPLICATE ${JSON.stringify(afterLease)}`);
  console.log(`     ${name}: notice from a new generation -> ${JSON.stringify(ign)}; then over ${2 * DROP_MS / 1000} s ${JSON.stringify(later)}; last SUB ${JSON.stringify(lastSub ? { standby: lastSub.standby ?? null, gen: lastSub.gen ?? null, via: (lastSub.via || []).length, attach: typeof lastSub.attach, keys: Object.keys(lastSub).sort().join(','), since: lastSub.since ?? null, hw: lastSub.hw ?? lastSub.sinceHw ?? null } : null)}`);
  return { start, afterLease, ign, later };
}
console.log('\n[A] the renewing peer: a backup whose root has gone');
const A1 = await sideA('A1 tombstone only', TP(1), { tomb: true });
const A2 = await sideA('A2 one body', TP(2), { body: true });
const A3 = await sideA('A3 nothing held', TP(3), {});
check('A3 CONTROL: a backup holding nothing lapses when its lease runs out and the role goes', A3.afterLease.lapsed === 1 && A3.afterLease.held === false, JSON.stringify(A3.afterLease));
check('A1 and A2 do NOT lapse: holding a tombstone, or a body, with the root gone is the 4.4(1) obligation, and the role is still held after the lease (a body-holder may instead have taken the root itself; both are printed above)', A1.afterLease.lapsed === 0 && A1.afterLease.held === true && A1.afterLease.isRoot === false && A2.afterLease.lapsed === 0 && A2.afterLease.held === true, JSON.stringify({ A1: A1.afterLease, A2: A2.afterLease }));
check('A1 and A2: a termination notice naming a NEW root\'s generation is not obeyed, the role is still held two DROP windows later, and A1 is STILL SENDING SUBs', A1.ign.length === 1 && A1.ign[0] === 'foreign-generation' && A1.later.held === true && A1.later.subsAfterNotice > 0 && A2.ign.length === 1 && A2.later.held === true, JSON.stringify({ A1: [A1.ign, A1.later], A2: [A2.ign, A2.later] }));

// ── SIDE B ──────────────────────────────────────────────────────────────
console.log('\n[B] the terminal node: SUBs from such a backup keep arriving, one every 5 s, for ten minutes');
{
  const ctx = manager();
  const topic = TP(7);
  const births = () => ctx.log('root-formed').length + 0;
  let refused = 0, at = T0, deliversBefore = 0;
  const firstRoleAt = [];
  for (; at <= T0 + 600_000; at += TICK) {
    const had = ctx.held(topic), dis = ctx.role(topic)?.dismantling === true;
    const d0 = ctx.sent('pubsub:deliver').length, r0 = ctx.log('seat-refused-dismantling').length;
    await sub(ctx, topic, B1, { standby: true, gen: gen(R_OLD, 1) });
    if (!had && ctx.held(topic)) firstRoleAt.push((at - T0) / 1000);
    if (ctx.log('seat-refused-dismantling').length > r0) { refused++; if (ctx.sent('pubsub:deliver').length > d0) deliversBefore++; }
    await ctx.tick(at);
  }
  const ev = (n) => ctx.log(n).length;
  const toB1 = (type) => ctx.sent(type, (r) => r.target === B1 || r.payload?.to === idHex(B1)).length;
  const out = { replicateFramesSent: ctx.sent('pubsub:replicate').length, deliverToTheSubscriber: toB1('pubsub:deliver'), sentTypes: [...new Set(ctx.routed.map((r) => r.type.replace('pubsub:', '')))], rootBornAtS: firstRoleAt, rootTransitionsToRoot: ctx.log('root-transition').filter((r) => r.ctx.isRoot === true).length, terminating: ev('topic-terminating'), terminated: ev('topic-terminated'), noticesSent: ev('topic-terminated-sent'), refusedWhileDismantling: refused, deliverSentOnARefusedSub: deliversBefore, deliversTotal: ctx.sent('pubsub:deliver').length, verifyWalks: ev('verify-walk') };
  console.log(`     observed: ${JSON.stringify(out)}`);
  check('B: ONE subscriber that never stops asking makes the terminal node root the topic MORE THAN ONCE in ten minutes: each root is empty, terminates, refuses that subscriber while it dismantles, and is born again at the next SUB after the role has gone', firstRoleAt.length >= 2 && out.terminating >= 2 && refused >= 1, JSON.stringify(out));
  check('B: a SUB refused by a dismantling root gets NO DELIVER, so nothing re-binds that subscriber during the refusal', out.deliverSentOnARefusedSub === 0, JSON.stringify(out));
  const gaps = firstRoleAt.slice(1).map((x, i) => x - firstRoleAt[i]);
  console.log(`     seconds between births: ${JSON.stringify(gaps)}  (production bursts were about 180 to 240 s apart)`);
}
console.log(`\nprobe_renewal_after_termination: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
