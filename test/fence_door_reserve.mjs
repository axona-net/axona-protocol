#!/usr/bin/env node
// =====================================================================
// fence_door_reserve.mjs — 4.161.0, Connection-Headroom v0.6 (axona-docs
// 06965ef4; Orion a20b9e5b, Aster 45f3ba3d CONCUR): a bridge keeps part of
// its incoming pool free for newcomers.
//
//   A. PROFILE + LEDGER. iTarget validated (≤ I); doorReserveTarget(50, 0.2)
//      = 40; a class-I reservation is refused 'target-I' at the target unless
//      it carries reserve:'door'; a door reservation is refused 'pool-I' at I.
//      closingOf counts CLOSING charges. Checks 1, 2.
//   B. THE OFFER. The mesh decides reserve:'door' from the LOCAL key through
//      the installed policy, never from the payload; a refusal carries the
//      policy's retryAfterMs. Checks 1, 3, 10.
//   C. THE OFFERER. retryAfterMs is clamped [1000, 30000]; a bootstrap handle
//      gets ONE retry timer per key (a matching rejection arms it, a bind or
//      cancelBootRetries ends it, at most 15); a node id gets no timer, and
//      AttemptGuard.notBefore makes allow() refuse until the time passes.
//      Checks 10, 10a, 17, 18.
//   D. PATHS. ping/pong carry `paths`: other peers, open, bound, fresh, not
//      0xFF, the channel's own peer excluded. The receiver keeps it on the
//      channel incarnation; legacy / stale / bridgeOnly block retirement; a
//      report from a replaced incarnation is not used. Checks 16, 16a, 16b, 9b.
//   E. THE COMMON STEP. Restore need = charged + reserved − closing − target;
//      one retire per interval shared by restore and degree; a newcomer in
//      its trial and a door client that is not path-eligible are never chosen
//      by EITHER caller; a close is pending until GONE and no second victim is
//      taken for it; with no eligible candidate, headroom-short counts why.
//      Checks 5, 6, 7, 13, 13a, 15, 15a.
//
// Run: node test/fence_door_reserve.mjs
// =====================================================================
import { MeshManager } from '../src/transport/web/mesh.js';
import { makePoolProfile, doorReserveTarget, PoolProfileError } from '../src/transport/web/pool_profile.js';
import { ChannelLedger } from '../src/transport/web/channel_ledger.js';
import { AttemptGuard } from '../src/dht/attemptGuard.js';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const tick = () => new Promise((r) => setTimeout(r, 0));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const J = (v) => JSON.stringify(v);
const throws = (fn) => { try { fn(); return false; } catch { return true; } };

class FakeDC { constructor() { this.readyState = 'connecting'; this.onopen = null; this.onclose = null; this.onmessage = null; this.onerror = null; this.sent = []; } send(s) { this.sent.push(s); } close() { this.readyState = 'closed'; } }
class FakePC {
  constructor() { FakePC.instances.push(this); this.connectionState = 'new'; this.iceConnectionState = 'new'; this.remoteDescription = null; this.localDescription = null; this.onconnectionstatechange = null; this.oniceconnectionstatechange = null; this.onicecandidate = null; this.ondatachannel = null; this._dc = null; this.closeCalls = 0; this.holdClose = false; }
  createDataChannel() { this._dc = new FakeDC(); return this._dc; }
  async createOffer() { return { type: 'offer', sdp: 'v=0 offer' }; }
  async createAnswer() { return { type: 'answer', sdp: 'v=0 answer' }; }
  async setLocalDescription(d) { this.localDescription = d; }
  async setRemoteDescription(d) { this.remoteDescription = d; }
  async addIceCandidate() {}
  async getStats() { return new Map(); }
  close() { this.closeCalls++; if (this.holdClose) return; this.confirmClose(); }
  confirmClose() { this.connectionState = 'closed'; queueMicrotask(() => { try { this.onconnectionstatechange?.(); } catch {} }); }
}
FakePC.instances = [];
globalThis.RTCPeerConnection = FakePC;

const hex = (n, region = '89') => (region + n.toString(16).padStart(64, '0')).slice(0, 66);
const isDoor = (k) => typeof k === 'string' && k.startsWith('d7:');
const doorRetry = (why, door) => door ? (['pool-I', 'inbound', 'phys'].includes(why) ? 2000 : null) : (why === 'target-I' ? 30000 : null);

function mkBridge({ I = 10, iTarget = 8, intervalMs = 40, minUptimeMs = 0, policy = true, maxPeers = 0, cInbound = 50, cooldownMs = 0, onRetire = null } = {}) {
  const sent = [];
  const logs = [];
  const mesh = new MeshManager({
    sendSignal: (to, payload) => sent.push({ to, payload }),
    log: (ev, d) => logs.push({ ev, d }),
    ledger: { pools: makePoolProfile({ M: 1, I, H: I + 1, cInbound: Math.min(cInbound, I), iTarget, promoteMs: 200 }), enforce: true, closeEscalateMs: 0 },
    degree: { maxPeers, slack: 0, intervalMs, minUptimeMs, cooldownMs, regionOf: (k) => (isDoor(k) ? 'aa' : k.slice(0, 2)) },
  });
  if (policy) mesh.setReservePolicy({ isDoorKey: isDoor, retryAfterMs: doorRetry, minPaths: 3, freshMs: 6000, ...(onRetire ? { onRetire } : {}) });
  return { mesh, sent, logs };
}
/** An inbound channel from `key`, opened, optionally bound. */
async function inbound(mesh, key, { bind = true, nodeHex = null } = {}) {
  await mesh.onSignal(key, { kind: 'sdp-offer', sdp: 'v=0 a', attempt: `a-${key}` }); await tick();
  const st = mesh._peers.get(key);
  if (!st) return null;
  if (!st.dc) st.pc.ondatachannel({ channel: new FakeDC() });
  st.dc.readyState = 'open'; st.dc.onopen(); await tick();
  if (bind) mesh.ledgerBind(key, nodeHex ?? (isDoor(key) ? hex(Math.floor(Math.random() * 1e9), '89') : key));
  return st;
}
const report = (st, paths, { at = Date.now() } = {}) => { st.pathsSeen = true; st.pathsRpt = { n: paths, inc: st.inc, at }; };

(async () => {
  console.log('fence_door_reserve: a bridge keeps room for one more (4.161.0, Connection-Headroom v0.6)');

  // ── A. profile + ledger ────────────────────────────────────────────
  {
    check('A1 doorReserveTarget(50, 0.2) = 40; (10, 0.2) = 8; (5, 0.01) = 4 (floor of one slot); r 0 → null', doorReserveTarget(50, 0.2) === 40 && doorReserveTarget(10, 0.2) === 8 && doorReserveTarget(5, 0.01) === 4 && doorReserveTarget(50, 0) === null);
    check('A2 a profile with iTarget > I is refused; iTarget absent stays null (every pre-4.161 profile)', throws(() => makePoolProfile({ M: 1, I: 10, iTarget: 11 })) && makePoolProfile({ M: 1, I: 10 }).iTarget === null);
    const L = new ChannelLedger({ enforce: true, pools: makePoolProfile({ M: 1, I: 10, H: 11, cInbound: 10, iTarget: 8 }) });
    const fill = (n, reserve = null) => { const out = []; for (let i = 0; i < n; i++) { const r = L.reserve({ cls: 'I', dir: 'in', reserve }); out.push(r); if (r.ok) { const t = `t${L._resSeq}`; L.allocate(t, `m${L._resSeq}`, 'in', r.token); L.negotiating(t); L.open(t); } } return out; };
    const a = fill(8);
    const ninth = L.reserve({ cls: 'I', dir: 'in' });
    check('A3 (check 1) eight relay channels charged: the ninth relay offer is refused target-I', a.every((r) => r.ok) && !ninth.ok && ninth.why === 'target-I', J(ninth));
    const d = fill(2, 'door');
    const d3 = L.reserve({ cls: 'I', dir: 'in', reserve: 'door' });
    check('A4 (check 2) door reservations are admitted up to I and refused pool-I past it', d.every((r) => r.ok) && !d3.ok && d3.why === 'pool-I', J(d3));
    check('A5 the ledger counts target-I refusals and reports the target', L.stats().refusedTargetI === 1 && L.stats().pools.iTarget === 8);
    L.closing('t1');
    check('A6 closingOf counts a CLOSING charge; charged still includes it until GONE', L.closingOf('I') === 1 && L.chargedOf('I') === 10);
    L.gone('t1');
    check('A7 at GONE the charge and the closing count both drop', L.closingOf('I') === 0 && L.chargedOf('I') === 9);
  }

  // ── B. the offer ──────────────────────────────────────────────────
  {
    // minUptime high: no relay may be retired here, so the reserve's own bound is what is seen.
    const { mesh, sent } = mkBridge({ I: 4, iTarget: 2, minUptimeMs: 1e9 });
    await inbound(mesh, hex(1)); await inbound(mesh, hex(2));
    await mesh.onSignal(hex(3), { kind: 'sdp-offer', sdp: 'v=0 a', attempt: 'att-r3' }); await tick();
    const rj = sent.find((s) => s.to === hex(3) && s.payload.kind === 'sdp-reject');
    check('B1 (checks 1, 10) a relay offer at the target is rejected target-I with retryAfterMs 30000', rj?.payload.reason === 'target-I' && rj?.payload.retryAfterMs === 30000, J(rj?.payload));
    await mesh.onSignal(hex(4), { kind: 'sdp-offer', sdp: 'v=0 a', attempt: 'att-r4', reserve: 'door' }); await tick();
    const rj4 = sent.find((s) => s.to === hex(4) && s.payload.kind === 'sdp-reject');
    check('B2 (check 3) a "reserve" field in the PAYLOAD is ignored: the relay is still refused target-I', rj4?.payload.reason === 'target-I', J(rj4?.payload));
    await mesh.onSignal('d6:c9', { kind: 'sdp-offer', sdp: 'v=0 a', attempt: 'att-old' }); await tick();
    check('B3 (check 3) a door key the policy does not own (old epoch) is refused target-I', sent.find((s) => s.to === 'd6:c9')?.payload.reason === 'target-I');
    await inbound(mesh, 'd7:c1', { bind: false }); await inbound(mesh, 'd7:c2', { bind: false });
    await mesh.onSignal('d7:c3', { kind: 'sdp-offer', sdp: 'v=0 a', attempt: 'att-d3' }); await tick();
    const rj5 = sent.find((s) => s.to === 'd7:c3' && s.payload.kind === 'sdp-reject');
    check('B4 (check 10) door offers fill the reserve; the next is refused pool-I with retryAfterMs 2000', mesh._peers.get('d7:c1')?.openedAt > 0 && mesh._peers.get('d7:c2')?.openedAt > 0 && rj5?.payload.reason === 'pool-I' && rj5?.payload.retryAfterMs === 2000, J(rj5?.payload));
    mesh.dispose();
    const { mesh: m2, sent: s2 } = mkBridge({ I: 4, iTarget: 2, policy: false });
    await inbound(m2, hex(1)); await inbound(m2, hex(2)); await inbound(m2, hex(3));
    check('B5 without a reserve policy the mesh behaves as 4.160: no target refusal comes from the mesh side (the ledger has no door flag, so a profile with iTarget refuses the 3rd), no retryAfterMs', s2.filter((s) => s.payload.kind === 'sdp-reject').every((s) => s.payload.retryAfterMs === undefined));
    m2.dispose();
  }

  // ── C. the offerer ────────────────────────────────────────────────
  {
    const { mesh } = mkBridge({ policy: false });
    await mesh._initiateTo('c-self-7'); await tick();
    const st = mesh._peers.get('c-self-7');
    await mesh.onSignal('c-self-7', { kind: 'sdp-reject', v: 1, attempt: st.attempt, generation: 'g', reason: 'pool-I', retryAfterMs: 0 });
    const r = mesh._bootRetry.get('c-self-7');
    check('C1 (check 10) a reject on a bootstrap handle arms ONE retry; retryAfterMs 0 is clamped to 1000', !!r && r.tries === 1 && !mesh._peers.has('c-self-7') && mesh._lastReject?.retryAfterMs === 1000, J(mesh._lastReject));
    await mesh.onSignal('c-self-7', { kind: 'sdp-reject', v: 1, attempt: 'stale-attempt', generation: 'g', reason: 'pool-I', retryAfterMs: 2000 });
    check('C2 (check 17) a rejection for an attempt that is not current arms nothing new', mesh._bootRetry.get('c-self-7') === r && r.tries === 1);
    mesh.cancelBootRetries();
    check('C3 (check 17) the socket closing (cancelBootRetries) clears every door retry', mesh._bootRetry.size === 0);
    const { mesh: mC } = mkBridge({ policy: false });
    await mC._initiateTo(hex(9)); await tick();
    const st9 = mC._peers.get(hex(9));
    await mC.onSignal(hex(9), { kind: 'sdp-reject', v: 1, attempt: st9.attempt, generation: 'g', reason: 'target-I', retryAfterMs: 600000 });
    check('C4 (checks 10, 10a) a node id gets NO mesh timer; ten minutes is clamped to 30000 for the dial guard', !mC._bootRetry.has(hex(9)) && mC.lastRejectFor(hex(9))?.retryAfterMs === 30000);
    mC.dispose();
    const g = new AttemptGuard();
    const t0 = 1_000_000;
    g.notBefore(hex(9), 30000, t0);
    check('C5 (check 10a) AttemptGuard.notBefore: allow() refuses before the time and allows after it', g.allow(hex(9), t0 + 1000) === false && g.allow(hex(9), t0 + 30001) === true);
    const src = (await import('node:fs')).readFileSync(new URL('../src/dht/AxonaPeer.js', import.meta.url), 'utf8');
    check('C6 (check 18) the hint reaches the guard only through this._attemptGuard?.notBefore (a null guard ignores it, no timer)', /this\._attemptGuard\?\.notBefore\?\.\(peerBig, rej\.retryAfterMs\)/.test(src));
    // exhaustion: 15 tries max
    const { mesh: m3 } = mkBridge({ policy: false });
    for (let i = 0; i < 16; i++) m3._scheduleBootRetry('c-self-8', `att-${i}`, 1000);
    check('C7 (check 10) the 16th rejection exhausts the retry; no timer remains', !m3._bootRetry.has('c-self-8'));
    // a bind ends the retry
    m3._scheduleBootRetry('c-self-9', 'x', 1000);
    m3._bootRetryDone('c-self-9');
    check('C8 (check 17) an open or bound channel on that key ends its retry', !m3._bootRetry.has('c-self-9'));
    mesh.dispose(); m3.dispose();
  }

  // ── D. paths ──────────────────────────────────────────────────────
  {
    const { mesh } = mkBridge({ I: 10, iTarget: 8 });
    const b = await inbound(mesh, 'd7:c1');
    const r1 = await inbound(mesh, hex(11)); const r2 = await inbound(mesh, hex(12)); const r3 = await inbound(mesh, hex(13));
    const br = await inbound(mesh, hex(14, 'ff'));
    const now = Date.now();
    for (const s of [r1, r2, r3, br]) s.lastRxAt = now;
    check('D1 (check 16a) paths counts open, bound, fresh, non-0xFF peers other than the channel\'s own: 3 relays, the bridge-region peer and the channel excluded', mesh._pathsFor(b, now) === 3, String(mesh._pathsFor(b, now)));
    r3.state = 'closing';
    check('D2 (check 16a) a peer whose channel is closing is not counted', mesh._pathsFor(b, now) === 2);
    r3.state = 'open'; r3.lastRxAt = now - 60_000;
    check('D3 (check 16a) a peer silent past the stale bound is not counted', mesh._pathsFor(b, now) === 2);
    r3.lastRxAt = now;
    check('D4 a channel that never reported is "legacy"', mesh._pathBlock(b, now) === 'legacy');
    mesh._recordPaths(b, { type: 'ping', paths: 3 }, now);
    check('D5 a fresh report of 3 on the current incarnation is eligible', mesh._pathBlock(b, now) === null && mesh.pathEligible('d7:c1', now));
    check('D6 (check 9b) at 5.9 s it is still fresh; at 6.1 s it is stale', mesh._pathBlock(b, now + 5900) === null && mesh._pathBlock(b, now + 6100) === 'stale');
    mesh._recordPaths(b, { type: 'pong', paths: 2 }, now);
    check('D7 (check 16) a report of 2 is bridgeOnly', mesh._pathBlock(b, now) === 'bridgeOnly');
    mesh._recordPaths(b, { type: 'pong', paths: 'three' }, now);
    check('D8 an invalid value clears eligibility', mesh._pathBlock(b, now) === 'stale');
    b.pathsRpt = { n: 5, inc: 'some-older-inc', at: now };
    check('D9 (check 16b) a report recorded for another incarnation is not used', mesh._pathBlock(b, now) === 'stale');
    const pings = [];
    b.dc.sent.length = 0;
    mesh._heartbeatTick?.(b);
    for (const s of b.dc.sent) { try { pings.push(JSON.parse(s)); } catch {} }
    const src = (await import('node:fs')).readFileSync(new URL('../src/transport/web/mesh.js', import.meta.url), 'utf8');
    check('D10 every ping and pong this kernel sends carries paths', /type: 'ping', hb: 1, t: now, since, paths: this\._pathsFor\(state, now\)/.test(src) && /type: 'pong', t: msg\.t, peerT: now, paths: this\._pathsFor\(state, now\)/.test(src));
    mesh.dispose();
  }

  // ── E. the common step ────────────────────────────────────────────
  {
    // Setup with nothing retirable (minUptime high), then the timer stopped so
    // each step below is driven by hand.
    const { mesh, logs } = mkBridge({ I: 10, iTarget: 4, intervalMs: 40, minUptimeMs: 1e9 });
    const relays = [];
    for (let i = 1; i <= 4; i++) relays.push(await inbound(mesh, hex(100 + i, i % 2 ? '89' : '8a')));
    const doors = [];
    for (let i = 1; i <= 4; i++) doors.push(await inbound(mesh, `d7:c${i}`));
    if (mesh._restoreTimer) { clearInterval(mesh._restoreTimer); mesh._restoreTimer = null; }
    mesh._degreeMinUptime = 0;
    for (const pc of FakePC.instances) pc.holdClose = true;   // closes confirm only when the fence says so
    check('E1 restore need = charged + reserved − closing − target = 8 − 4', mesh._restoreNeed() === 4, String(mesh._restoreNeed()));
    mesh._lastRetireAt = 0;
    const byKey = new Map([...relays, ...doors].map((st) => [st.peerId, st]));
    const v1 = mesh._retireOne('restore');
    check('E2 (check 6) a newcomer inside its trial is never chosen; a relay is', !!v1 && !isDoor(v1), String(v1));
    const v2 = mesh._retireOne('restore');
    check('E3 (checks 7, 15) a second call inside the interval retires nothing (one clock for every caller)', v2 === null);
    check('E4 (check 13) the victim is PENDING until GONE, and the need already subtracts its CLOSING charge', mesh._pendingRetire.size === 1 && mesh._restoreNeed() === 3, J({ p: mesh._pendingRetire.size, n: mesh._restoreNeed() }));
    await sleep(45);
    const v3 = mesh._retireOne('restore');
    check('E5 (check 13a) with that close still unconfirmed, the next tick takes a DIFFERENT channel and never the pending one', !!v3 && v3 !== v1 && mesh._pendingRetire.size === 2, J({ v1, v3 }));
    byKey.get(v1).pc.confirmClose(); await tick(); await tick();
    check('E6 (check 13) at GONE the pending entry clears once; the need is unchanged by the confirmation (it was already subtracted)', mesh._pendingRetire.size === 1 && mesh._restoreNeed() === 2, J({ p: mesh._pendingRetire.size, n: mesh._restoreNeed() }));
    byKey.get(v3).pc.confirmClose(); await tick(); await tick();
    for (const pc of FakePC.instances) pc.holdClose = false;
    // degree caller shares the clock and the eligibility
    const { mesh: m2, logs: l2 } = mkBridge({ I: 10, iTarget: 8, intervalMs: 40, maxPeers: 2 });
    const d1 = await inbound(m2, 'd7:c1'); const d2 = await inbound(m2, 'd7:c2'); const d3 = await inbound(m2, 'd7:c3');
    for (const s of [d1, d2, d3]) s.boundAt = Date.now() - 1000;   // past the 200 ms trial
    m2._lastRetireAt = 0;
    m2._enforceDegree();
    const short = l2.filter((x) => x.ev === 'headroom-short').pop();
    check('E7 (checks 5, 15, 16) the DEGREE path never takes a door client that is not path-eligible; the shortfall names them legacy', m2._peers.has('d7:c1') && m2._peers.has('d7:c2') && m2._peers.has('d7:c3') && short?.d.caller === 'degree' && short?.d.legacy === 3, J(short?.d));
    report(d2, 3);
    m2._lastRetireAt = 0;
    m2._enforceDegree();
    check('E8 (check 16) the client reporting paths 3 becomes the one candidate and is retired', !m2._peers.has('d7:c2') && m2._peers.has('d7:c1') && m2._peers.has('d7:c3'));
    const v5 = m2._retireOne('restore');
    check('E9 (check 15) a restore call right after the degree retire is inside the shared interval: nothing', v5 === null);
    // 15a: degree need is its own cap test, closes not subtracted again
    const src = (await import('node:fs')).readFileSync(new URL('../src/transport/web/mesh.js', import.meta.url), 'utf8');
    const ed = src.slice(src.indexOf('_enforceDegree() {'), src.indexOf('/** Degree accounting for /diag'));
    check('E10 (check 15a) the degree need is the open count against the cap, with no pending or closing subtracted', /if \(open\.length <= this\._degreeMax \+ this\._degreeSlack\) return;/.test(ed) && !/closingOf|_pendingRetire\.size/.test(ed.slice(0, ed.indexOf('_retireOne('))));
    check('E11 reserveStats reports target, need, pending and the held door clients by reason', (() => { const s = m2.reserveStats(); return s && s.target === 8 && typeof s.need === 'number' && s.held && 'legacy' in s.held && 'bridgeOnly' in s.held; })(), J(m2.reserveStats()));
    // timer: the pass drains to the target with NO new channel opening (check 7)
    for (const pc of FakePC.instances) pc.holdClose = false;
    const { mesh: m3 } = mkBridge({ I: 10, iTarget: 2, intervalMs: 30 });
    for (let i = 1; i <= 6; i++) await inbound(m3, hex(200 + i, i % 3 === 0 ? '8b' : '89'));
    // inbound() opening kicked the restore already; wait for the timer to drain
    await sleep(400);
    check('E12 (check 7) the restore timer alone drains to the target and stops', m3._restoreNeed() <= 0 && m3._restoreTimer === null && m3._ledger.chargedOf('I') === 2, J(m3.reserveStats()));
    m3.dispose();
    check('E13 dispose clears the restore timer and the pending set', m3._restoreTimer === null && m3._pendingRetire.size === 0);
    mesh.dispose(); m2.dispose();
  }

  // ── F. Orion DRB-1: paths is judged by the BOUND identity ─────────
  {
    const { mesh } = mkBridge({ I: 12, iTarget: 12 });
    const ownId = hex(900);
    const b = await inbound(mesh, 'd7:c1', { nodeHex: ownId });
    // Channels signalled through the socket are keyed by a handle, not a node id.
    const c1 = await inbound(mesh, 'c1', { nodeHex: hex(21) });
    const c2 = await inbound(mesh, 'c2', { nodeHex: hex(22) });
    const c3 = await inbound(mesh, 'c3', { nodeHex: hex(23).toUpperCase() });
    const now = Date.now();
    for (const st of [c1, c2, c3]) st.lastRxAt = now;
    check('F1 (DRB-1a) three bound 0x89 channels keyed by socket handles c1..c3 count as 3 (they counted 0 by key)', mesh._pathsFor(b, now) === 3, String(mesh._pathsFor(b, now)));
    const dup = await inbound(mesh, 'c4', { nodeHex: hex(21) }); dup.lastRxAt = now;
    check('F2 (DRB-1b) a second channel to the SAME identity adds nothing: DISTINCT peers', mesh._pathsFor(b, now) === 3, String(mesh._pathsFor(b, now)));
    const self = await inbound(mesh, 'c5', { nodeHex: ownId }); self.lastRxAt = now;
    const br = await inbound(mesh, 'c6', { nodeHex: hex(24, 'ff') }); br.lastRxAt = now;
    check('F3 a channel bound to the asking channel\'s own identity, and one bound in the 0xFF region, are not counted', mesh._pathsFor(b, now) === 3, String(mesh._pathsFor(b, now)));
    c3.dc.readyState = 'closing';
    check('F4 (check 16a) a channel whose data channel is no longer open is not counted, though its state still reads open', c3.state === 'open' && mesh._pathsFor(b, now) === 2, String(mesh._pathsFor(b, now)));
    mesh.ledgerUnbind('c2');
    check('F5 (DRB-1b) ledgerUnbind clears boundAt and the identity: the channel stops counting at once', c2.boundAt === 0 && c2.boundNodeId === null && mesh._pathsFor(b, now) === 1, J({ at: c2.boundAt, n: mesh._pathsFor(b, now) }));
    mesh.dispose();
  }

  // ── G. Orion DRB-2: the retire cooldown expires, and is enforced ──
  {
    const fsG = await import('node:fs');
    const retired = [];
    const { mesh, sent, logs } = mkBridge({ I: 10, iTarget: 4, intervalMs: 20, minUptimeMs: 1e9, cooldownMs: 150, onRetire: (k, nid) => retired.push([k, nid]) });
    const R1 = hex(301), R2 = hex(302);   // one region: the selector never takes a region's last channel
    await inbound(mesh, R1); await inbound(mesh, R2);
    for (let i = 1; i <= 3; i++) { const d = await inbound(mesh, `d7:g${i}`); d.boundAt = Date.now() - 1000; }   // past the trial, never reported: held as legacy
    if (mesh._restoreTimer) { clearInterval(mesh._restoreTimer); mesh._restoreTimer = null; }
    mesh._degreeMinUptime = 0; mesh._lastRetireAt = 0;
    const v1 = mesh._retireOne('restore');
    await tick(); await tick();
    check('G1 a relay is retired for the target, and the policy owner is told who (key and bound identity)', (v1 === R1 || v1 === R2) && retired.length === 1 && retired[0][0] === v1 && retired[0][1] === v1, J({ v1, retired, need: mesh._restoreNeed(), short: mesh.reserveStats().lastShort, peers: [...mesh._peers.keys()].map((k) => k.slice(0, 8)) }));
    mesh._retire('d7:g3', 'fence'); await tick(); await tick();   // room below the target, so the refusal below is the cooldown's alone
    const n0 = sent.length;
    await mesh.onSignal(v1, { kind: 'sdp-offer', sdp: 'v=0 b', attempt: 'again-1' }); await tick();
    const rej = sent.slice(n0).find((x) => x.payload?.kind === 'sdp-reject');
    check('G2 (check 8) its re-dial INSIDE the cooldown is refused "cooldown" with a retryAfterMs in [1000, 30000], and takes no slot', !mesh._peers.has(v1) && rej?.payload?.reason === 'cooldown' && rej.payload.retryAfterMs >= 1000 && rej.payload.retryAfterMs <= 30000 && mesh.reserveStats().refusedCooldown === 1, J(rej?.payload));
    await sleep(170);
    const back = await inbound(mesh, v1);
    check('G3 after the cooldown the same relay is admitted again', !!back && mesh._peers.has(v1));
    check('G4 (DRB-2a) and it is NOT exempt from retirement for the life of the bridge: the cooldown read has expired and removed the entry', mesh._cooldownActive(v1) === false && !mesh._retiredRecently.has(v1));
    // Second cycle, by the restore timer itself: the other relay is cooling, so
    // the returned one is the only candidate. Before DRB-2 its old entry never
    // expired and it could never be chosen again.
    const other = v1 === R1 ? R2 : R1;
    mesh._retiredRecently.set(other, Date.now() + 10_000);   // cooling throughout
    mesh._lastRetireAt = 0;
    { const d = await inbound(mesh, 'd7:g4'); d.boundAt = Date.now() - 1000; }   // a newcomer takes a reserve slot: one above the target
    await sleep(80);
    check('G5 (DRB-2a) second cycle: the returned relay is retired a SECOND time; the relay still cooling is not taken', !mesh._peers.has(v1) && mesh._peers.has(other) && retired.length === 2 && retired[1][0] === v1, J({ retired: retired.map((r) => r[0].slice(-3)), peers: [...mesh._peers.keys()].map((k) => k.slice(-4)), short: mesh.reserveStats().lastShort }));
    check('G6 the three source sites read the EXPIRING cooldown, never a bare has()', (() => { const src = fsG.readFileSync(new URL('../src/transport/web/mesh.js', import.meta.url), 'utf8'); return !/inCooldown:\s+this\._retiredRecently\.has\(/.test(src) && (src.match(/this\._cooldownActive\(st\.peerId, now\)/g) || []).length === 3; })());
    mesh.dispose();
  }

  // ── H. Orion DRB-3: a not-before hold survives a late pathDelivered ──
  {
    const { AttemptGuard } = await import('../src/dht/attemptGuard.js');
    const g = new AttemptGuard({});
    const id = BigInt('0x' + hex(777));
    const t0 = 1_000_000;
    const k = g.begin(id, undefined, t0);
    g.release(id, k, t0 + 5);                 // the reject came back: token released...
    g.notBefore(id, 30_000, t0 + 5);          // ...with a 30 s hint
    g.pathDelivered(id, t0 + 9);              // the routed send that carried the offer settles AFTER the reject
    check('H1 (DRB-3) notBefore then pathDelivered: allow() is still false inside the hold', g.allow(id, t0 + 1000) === false && g.allow(id, t0 + 29_000) === false);
    check('H2 and true once the not-before time has passed', g.allow(id, t0 + 30_010) === true);
    const id2 = BigInt('0x' + hex(778));
    g.notBefore(id2, 30_000, t0);
    const k2 = g.begin(id2, undefined, t0 + 31_000);
    g.notBefore(id2, 30_000, t0 + 31_001);
    g.release(id2, k2, t0 + 31_002);
    check('H3 (DRB-3) release after a hint keeps the hold too', g.allow(id2, t0 + 40_000) === false && g.allow(id2, t0 + 61_010) === true);
    g.pathDelivered(id, t0 + 31_000);
    check('H4 with no hold left the idle entry is dropped as before', g.attemptsOf(id) === 0 && g._state.size === 1, String(g._state.size));
  }

  console.log(`\nfence_door_reserve: ${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})().catch((err) => { console.error(err); process.exit(1); });
