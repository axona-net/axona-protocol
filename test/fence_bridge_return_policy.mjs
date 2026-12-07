#!/usr/bin/env node
// fence_bridge_return_policy — 4.163.0. The POLICY of the periodic bridge
// return (axona-docs architecture/Bridge-Return-v0.4.md, item 5), driven
// with a fake clock and a seeded random source. No socket, no timer.
//
//   A. THE TIMER (check 14). One phase per node, stable across periods; a
//      missed tick is skipped, never replayed; the mean interval is the period.
//   B. WHICH BRIDGE (checks 13, 18). Never the first bridge while another
//      seed is usable; the picks spread across the other seeds; the first
//      bridge is the fallback and the only choice when it is the only seed.
//      No directory entry is ever picked: 100 signed entries beside 2 seeds
//      give 0 picks outside the seeds.
//   C. COOLDOWN (5.5). 1, 2, 4 … periods to a 6 h ceiling; a cooling seed
//      does not stall the other; success clears it.
//   D. THE BOOK (check 17). Timestamp 0, a future stamp and an old stamp
//      are refused at ingest AND at read; a partial replay never shrinks the
//      book; an older entry never replaces a newer one; a saved book reloads
//      through the same checks and never carries a node id.
//   E. THE EXPLORATORY NAME (5.6). Not self, not held, not the bridge's own
//      handle, not recently tried; the recent set is BOUNDED, so a small
//      fleet is never exhausted for ever.
import {
  BRIDGE_RETURN_DEFAULTS as D, drawPhase, nextTickAt, entryTimestampOk,
  BridgeReturnPlan, RecentAttempts, chooseExploratory, BridgeBook, ReturnStats, RETURN_OUTCOMES,
} from '../src/bridgeReturn.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const throws = (fn) => { try { fn(); return false; } catch { return true; } };
// mulberry32: a seeded source so every run draws the same numbers.
const seeded = (a) => () => { a |= 0; a = (a + 0x6D2B79F5) | 0; let t = Math.imul(a ^ (a >>> 15), 1 | a); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296; };

const P = D.periodMs;

console.log('A. the timer');
{
  const rnd = seeded(1);
  const phases = Array.from({ length: 2000 }, () => drawPhase(P, rnd));
  check('A1 every phase is inside [0, period)', phases.every((p) => Number.isSafeInteger(p) && p >= 0 && p < P));
  const mean = phases.reduce((a, b) => a + b, 0) / phases.length;
  check('A2 phases are spread over the whole period', Math.abs(mean - P / 2) < P * 0.03 && Math.min(...phases) < P * 0.01 && Math.max(...phases) > P * 0.99, `mean ${mean}`);
  const phase = 7 * 60 * 1000, origin = 1_000_000;
  const t1 = nextTickAt({ originMs: origin, phaseMs: phase, periodMs: P, now: origin });
  check('A3 the first tick is origin + phase', t1 === origin + phase, String(t1));
  const t2 = nextTickAt({ originMs: origin, phaseMs: phase, periodMs: P, now: t1 });
  const t3 = nextTickAt({ originMs: origin, phaseMs: phase, periodMs: P, now: t2 });
  check('A4 consecutive ticks are exactly one period apart', t2 - t1 === P && t3 - t2 === P, `${t2 - t1} ${t3 - t2}`);
  // The node sleeps through 3.5 periods: it gets ONE tick, the next on the lattice.
  const woke = t1 + 3.5 * P;
  const t4 = nextTickAt({ originMs: origin, phaseMs: phase, periodMs: P, now: woke });
  check('A5 a missed tick is skipped: the next tick is on the lattice and in the future', t4 === t1 + 4 * P && t4 > woke, String(t4 - t1));
  check('A6 the phase survives the gap', (t4 - origin) % P === phase);
  check('A7 a tick is strictly after now', nextTickAt({ originMs: origin, phaseMs: phase, periodMs: P, now: t4 }) === t4 + P);
  check('A8 bad arguments throw', throws(() => nextTickAt({ originMs: 0, phaseMs: P, periodMs: P, now: 0 })) && throws(() => drawPhase(0)) && throws(() => drawPhase(P, () => 1)));
}

console.log('B. which bridge');
{
  const A = 'wss://a.example', B = 'wss://b.example', C = 'wss://c.example', E = 'wss://e.example';
  const plan = new BridgeReturnPlan({ seeds: [A, B, C, E], firstBridgeUrl: A });
  const rnd = seeded(2);
  const counts = { [B]: 0, [C]: 0, [E]: 0 }; let firstPicked = 0, fallbackOk = 0;
  const N = 3000;
  for (let i = 0; i < N; i++) {
    const order = plan.pick(i * P, rnd);
    if (order[0] === A) firstPicked++; else counts[order[0]]++;
    if (order.length === 2 && order[1] === A) fallbackOk++;
  }
  check('B1 the first bridge is never the pick while another seed is usable', firstPicked === 0, String(firstPicked));
  check('B2 the picks spread across the other seeds within 10 percent of even', Object.values(counts).every((c) => Math.abs(c - N / 3) < N / 3 * 0.10), JSON.stringify(counts));
  check('B3 the first bridge is the one fallback, second in the order', fallbackOk === N);
  check('B4 a session never has more than two addresses', plan.pick(0, rnd).length <= D.maxDials);
  const solo = new BridgeReturnPlan({ seeds: [A], firstBridgeUrl: A });
  check('B5 with one seed the first bridge is the only choice', JSON.stringify(solo.pick(0, rnd)) === JSON.stringify([A]));
  const none = new BridgeReturnPlan({ seeds: [], firstBridgeUrl: null });
  check('B6 with no seed nothing is dialled', none.pick(0, rnd).length === 0);
  check('B7 the first bridge cannot be reassigned', throws(() => { 'use strict'; plan.firstBridgeUrl = B; }) && plan.firstBridgeUrl === A);
  check('B8 a seed that is not an address refuses construction', throws(() => new BridgeReturnPlan({ seeds: ['http://x'] })) && throws(() => new BridgeReturnPlan({ seeds: 'wss://x' })));
  // Check 18: the directory holds 100 signed entries; the plan has 2 seeds.
  const book = new BridgeBook();
  const now = 1_800_000_000_000;
  for (let i = 0; i < 100; i++) book.ingest({ url: `wss://dir-${i}.example`, lat: 0, lng: 0, ts: now - 1000 }, { author: 'a'.repeat(64), now });
  const two = new BridgeReturnPlan({ seeds: [A, B], firstBridgeUrl: A });
  let outside = 0;
  for (let i = 0; i < 2000; i++) for (const u of two.pick(now + i * P, rnd)) if (u !== A && u !== B) outside++;
  check('B9 100 directory entries beside 2 seeds: 0 picks outside the seeds', book.size === 100 && outside === 0, `book ${book.size} outside ${outside}`);
}

console.log('C. cooldown');
{
  const A = 'wss://a.example', B = 'wss://b.example', C = 'wss://c.example';
  const plan = new BridgeReturnPlan({ seeds: [A, B, C], firstBridgeUrl: A });
  const rnd = seeded(3);
  const steps = []; let now = 0;
  for (let i = 0; i < 8; i++) steps.push(plan.recordFailure(B, now));
  check('C1 a failed address cools for 1, 2, 4, 8, 16 periods', steps.slice(0, 5).every((ms, i) => ms === P * 2 ** i), steps.map((s) => s / P).join(','));
  check('C2 the cooldown stops at 6 hours', steps.slice(5).every((ms) => ms === D.cooldownCeilMs) && Math.max(...steps) === 6 * 3600 * 1000);
  let pickedB = 0, pickedC = 0;
  for (let i = 0; i < 200; i++) { const o = plan.pick(now + 1, rnd); if (o[0] === B) pickedB++; if (o[0] === C) pickedC++; }
  check('C3 a cooling seed is not picked and does not stall the other', pickedB === 0 && pickedC === 200, `${pickedB} ${pickedC}`);
  check('C4 it is picked again when the cooldown ends', (() => { for (let i = 0; i < 200; i++) if (plan.pick(D.cooldownCeilMs + 1, rnd)[0] === B) return true; return false; })());
  plan.recordFailure(C, now); plan.recordSuccess(C);
  check('C5 a success clears the cooldown and the count', !plan.isCooling(C, now + 1) && plan.recordFailure(C, now) === P);
  const p2 = new BridgeReturnPlan({ seeds: [A, B], firstBridgeUrl: A });
  p2.recordFailure(A, 0);
  check('C6 a cooling first bridge is not offered as the fallback', JSON.stringify(p2.pick(1, rnd)) === JSON.stringify([B]));
  p2.recordFailure(B, 0);
  check('C7 every address cooling: nothing is dialled', p2.pick(1, rnd).length === 0);
  check('C8 the snapshot names what is cooling', p2.snapshot(1).cooling.length === 2 && p2.snapshot(P * 10).cooling.length === 0);
}

console.log('D. the book');
{
  const now = 1_800_000_000_000;
  const e = (url, ts, extra = {}) => ({ url, lat: 10, lng: 20, label: 'x', ver: '1', ts, ...extra });
  check('D1 timestamp 0 is refused', !entryTimestampOk(0, now) && !entryTimestampOk(-5, now) && !entryTimestampOk(NaN, now) && !entryTimestampOk(undefined, now));
  check('D2 a stamp ahead of the clock by more than the skew is refused', !entryTimestampOk(now + D.skewMs + 1, now) && entryTimestampOk(now + D.skewMs, now));
  check('D3 a stamp older than 48 h is refused', !entryTimestampOk(now - D.maxAgeMs - 1, now) && entryTimestampOk(now - D.maxAgeMs, now));
  const book = new BridgeBook();
  check('D4 ingest refuses timestamp 0, the future and the missing stamp',
    !book.ingest(e('wss://z.example', 0), { now }) && !book.ingest(e('wss://f.example', now + 10 * D.skewMs), { now }) &&
    !book.ingest({ url: 'wss://m.example', lat: 0, lng: 0 }, { now }) && book.size === 0 && book.refused.timestamp === 3, JSON.stringify(book.refused));
  check('D5 ingest refuses a malformed entry and a plain-ws address', !book.ingest(null, { now }) && !book.ingest(e('ws://plain.example', now), { now }) && !book.ingest(e('wss://ok.example', now, { lat: 200 }), { now }) && book.refused.malformed === 3);
  for (const u of ['a', 'b', 'c']) book.ingest(e(`wss://${u}.example`, now - 1000), { author: 'f'.repeat(64), now });
  check('D6 three good entries are held', book.size === 3);
  // A partial replay: only one of the three comes back.
  book.ingest(e('wss://a.example', now - 500), { now });
  check('D7 a partial replay never shrinks the book', book.size === 3 && book.entries(now).find((r) => r.url === 'wss://a.example').ts === now - 500);
  check('D8 an older entry never replaces a newer one', !book.ingest(e('wss://a.example', now - 900), { now }) && book.entries(now).find((r) => r.url === 'wss://a.example').ts === now - 500);
  const later = now + D.maxAgeMs;
  check('D9 an entry that aged out is gone at read', book.entries(later).length === 0 && book.size === 0);
  // Persistence.
  const b2 = new BridgeBook();
  b2.ingest(e('wss://a.example', now - 10, { turn: 'turn:a.example:3478' }), { author: 'f'.repeat(64), now });
  const saved = JSON.parse(JSON.stringify(b2.toJSON()));
  check('D10 the saved book holds no node id', !/nodeId|"id"|transport/i.test(JSON.stringify(saved)) && saved.entries[0].author === 'f'.repeat(64));
  const b3 = new BridgeBook();
  check('D11 a saved book reloads', b3.load(saved, { now }) === 1 && b3.entries(now)[0].url === 'wss://a.example' && b3.entries(now)[0].turn[0] === 'turn:a.example:3478');
  const b4 = new BridgeBook();
  const planted = { v: 1, entries: [e('wss://never.example', 0), e('wss://future.example', now + 10 * D.maxAgeMs), { url: 'wss://x.example' }, 'junk', null] };
  check('D12 a hand-edited file cannot plant a stamp that never ages', b4.load(planted, { now }) === 0 && b4.size === 0);
  check('D13 a file of the wrong shape loads nothing', b4.load({ v: 2, entries: [] }, { now }) === 0 && b4.load('x', { now }) === 0 && b4.load(null, { now }) === 0);
  check('D14 a book loaded long after it was saved offers nothing stale', (() => { const b = new BridgeBook(); b.load(saved, { now: later + 1 }); return b.size === 0; })());
  const small = new BridgeBook({ max: 2 });
  small.ingest(e('wss://1.example', now), { now }); small.ingest(e('wss://2.example', now), { now });
  check('D15 the book is bounded', !small.ingest(e('wss://3.example', now), { now }) && small.size === 2 && small.refused.full === 1);
}

console.log('E. the exploratory name');
{
  const rnd = seeded(5); const now = 1000;
  const self = 'aa11', held = new Set(['bb22']);
  const sample = ['AA11', 'bb22', 'c-self-17', 'cc33', 'cc33', 42, '', 'dd44'];
  const picks = new Set(); for (let i = 0; i < 200; i++) picks.add(chooseExploratory(sample, { self, isHeld: (x) => held.has(x), now, rnd }));
  check('E1 never self, a held peer, the bridge handle or a non-string', [...picks].sort().join(',') === 'cc33,dd44', [...picks].join(','));
  const recent = new RecentAttempts({ max: 2, ttlMs: 10_000 });
  recent.add('cc33', now);
  check('E2 a recently tried name is left out', (() => { for (let i = 0; i < 50; i++) if (chooseExploratory(sample, { self, isHeld: (x) => held.has(x), recent, now, rnd }) !== 'dd44') return false; return true; })());
  recent.add('dd44', now);
  check('E3 nothing left: null, not a dial', chooseExploratory(sample, { self, isHeld: (x) => held.has(x), recent, now, rnd }) === null);
  check('E4 the recent set forgets after its window', chooseExploratory(sample, { self, isHeld: (x) => held.has(x), recent, now: now + 10_001, rnd }) !== null);
  const r2 = new RecentAttempts({ max: 2, ttlMs: 1e9 });
  r2.add('1', 0); r2.add('2', 0); r2.add('3', 0);
  check('E5 the recent set is bounded: the oldest is forgotten first', r2.size === 2 && !r2.has('1', 1) && r2.has('2', 1) && r2.has('3', 1));
  // A fleet of 58 ids and a set of 64: after every id has been tried once, the
  // node can still choose, because the window and the bound both let go.
  const fleet = Array.from({ length: 58 }, (_, i) => `n${i}`);
  const r3 = new RecentAttempts(); let t = 0, nulls = 0;
  for (let i = 0; i < 2000; i++) { t += P; const c = chooseExploratory(fleet, { recent: r3, now: t, rnd }); if (c === null) nulls++; else r3.add(c, t); }
  check('E6 a 58-node fleet is never exhausted for ever', nulls < 2000 * 0.75 && chooseExploratory(fleet, { recent: r3, now: t + D.recentTtlMs + 1, rnd }) !== null, `nulls ${nulls}`);
  check('E7 a sample that is not an array gives null', chooseExploratory(null) === null && chooseExploratory({}) === null);
  // PREFER THE BRIDGE'S ORDER: a bridge lists the peers it holds a channel to first.
  const ordered = ['live1', 'live2', 'old1', 'old2'];
  const firsts = new Set(); for (let i = 0; i < 100; i++) firsts.add(chooseExploratory(ordered, { rnd, prefer: 'first' }));
  check('E8 prefer first: always the first eligible entry, never a later one', firsts.size === 1 && firsts.has('live1'));
  check('E9 prefer first skips self, held and recent entries in order', chooseExploratory(['SELF', 'held', 'c-self-9', 'tried', 'next', 'last'], { self: 'self', isHeld: (x) => x === 'held', recent: (() => { const r = new RecentAttempts(); r.add('tried', 5); return r; })(), now: 6, rnd, prefer: 'first' }) === 'next');
  const spread = new Set(); for (let i = 0; i < 200; i++) spread.add(chooseExploratory(ordered, { rnd }));
  check('E10 without prefer the draw is still uniform over the eligible entries', spread.size === 4);
}

console.log('F. the counters');
{
  const s = new ReturnStats();
  s.attempt('wss://b.example'); s.timeout('wss://b.example'); s.attempt('wss://a.example', { fallback: true }); s.hello('wss://a.example'); s.end('hello');
  const snap = s.snapshot();
  check('F1 attempts, timeouts and fallbacks are counted per address', snap.byUrl['wss://b.example'].timeouts === 1 && snap.byUrl['wss://a.example'].fallbackTo === 1 && snap.byUrl['wss://a.example'].hellos === 1);
  check('F2 a session ends under exactly one outcome', snap.sessions === 1 && Object.values(snap.outcomes).reduce((a, b) => a + b, 0) === 1 && snap.outcomes.hello === 1);
  check('F3 an unknown outcome throws', throws(() => s.end('fine')) && RETURN_OUTCOMES.length === 7);
}

console.log(`\n${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
