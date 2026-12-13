// fence_hold_released_on_departure.mjs — a step-down hold toward a root that was
// a live neighbour and has LEFT is released (4.173.0).
//
// #council, 2026-12-12 12:08:43Z to 12:13:46Z. A node joined, meshed directly
// with the droplet relay that held the root of an EMPTY #council, beaconed as a
// closer root, and left. The droplet had stood down with nothing to merge and
// held for the full STEPDOWN_HOLD_MS toward a node that no longer existed. Its
// journal: 326 `undeliverable … step-down-hold`, then `root-hold-expired heldS 302`.
//
// What this fences:
//   A. the outage shape: held root was a neighbour, left, role reaped. The next
//      bare SUB releases the hold and roots HERE. (Mutant: remove the release in
//      _holdIntercept -> the SUB is answered undeliverable and no root forms.)
//   B. the same with the role still present: promote() takes the seat back.
//      (Mutant: remove the release in _holdBlocks -> promote refused.)
//   C. PRESERVED, GH #58: a held root that was NEVER a neighbour keeps its hold
//      for the full STEPDOWN_HOLD_MS. (Mutant: drop the `seen` test -> released.)
//   D. PRESERVED: a held root that left our neighbour set but is still named by
//      a fresh beacon keeps its hold; once that beacon is stale, it is released.
//   E. PRESERVED: the accepted-winner hold of a merge is never released early.
//   F. a held root that is STILL a neighbour is forwarded to, not released.
//   G. a neighbour the list names but with NO open channel is never `seen`.
//   H. the channel closed while the list still names the peer: released.
//   K. the same through the intercept: the SUB is not pinned to the dead peer.
//   L. cached neighbour plus a beacon record: no forward to the dead peer while
//      the beacon is fresh, released once it is aged (Aster 513ea06e, Orion ebd50f22).
//   I. an adapter with no isLive: the early release is off.
//   J. an ordinary disconnect and redial under a fresh beacon: never released.
//   M. liveCloserRoot alone: the list counts only where there is no isLive.
//   (G to J answer Aster fff8d237: the evidence is the channel, not the list.)
//
// Run: node test/fence_hold_released_on_departure.mjs
import { AxonaManager } from '../src/pubsub/AxonaManager.js';
import { sealTestDht } from './lib/testCapability.mjs';
import { makeMergeState } from '../src/pubsub/rootClaim.js';

let passed = 0, failed = 0;
const check = (label, cond, extra = '') => {
  if (cond) { console.log(`  ✓ ${label}`); passed++; }
  else      { console.log(`  ✗ ${label} ${extra}`); failed++; }
};
const idHex = (big) => big.toString(16).padStart(66, '0');

// `nb.list` is what dht.neighbors() names. `nb.live` is what dht.isLive answers:
// the peers with an OPEN CHANNEL. They are kept apart on purpose. On the real
// adapter neighbors() falls back to the synaptome when no peer is bound, and the
// synaptome keeps peers whose channels are gone (Aster fff8d237). `nb.live = null`
// (the default) means "the same as the list"; `withLive: false` builds an adapter
// with no isLive at all.
function makeManager({ selfBig, neighbors = [], withLive = true } = {}) {
  const routed = [];
  const logs = [];
  const clock = { t: 1_000_000 };
  const nb = { list: neighbors.slice(), live: null };
  const dht = {
    getSelfId: () => selfBig,
    onRoutedMessage: () => {},
    verdictsSupported: false,
    routeMessage: (target, type, payload) => { routed.push({ target, type, payload }); },
    neighbors: () => nb.list.map(idHex),
    bridgeId: () => null,
  };
  if (withLive) dht.isLive = (big) => (nb.live ?? nb.list).includes(big);
  const am = new AxonaManager({ dht: sealTestDht(dht), emitLog: (lvl, ev, ctx) => logs.push({ lvl, ev, ctx }) });
  am._now = () => clock.t;
  return { am, rc: am._rootClaim, routed, logs, clock, nb };
}
const has = (logs, ev) => logs.some((l) => l.ev === `pubsub:${ev}`);
const undeliv = (logs) => logs.filter((l) => l.ev === 'pubsub:undeliverable' && l.ctx?.why === 'step-down-hold').length;

async function main() {
  console.log('step-down hold released when the held root departs\n');
  const SELF = (0x80n << 248n) | 0x1000n;
  const T    = SELF ^ 0x10n;
  const NEAR = T ^ 0x1n;                               // strictly closer to T than self
  const SUBR = (0x80n << 248n) | 0x9999n;
  const OTHER = (0x80n << 248n) | 0x7777n;            // an unrelated peer
  const bare = { via: [] };
  const terminal = { isTerminal: true };
  const sub = () => ({ topicId: idHex(T), via: [], subscriberId: idHex(SUBR), since: 0 });

  // ── A. the outage: neighbour root, departed, role reaped, bare SUB ──────
  {
    const { am, rc, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    rc.become(T, 'sub-terminal');
    check('A precondition: demote toward the neighbour root', rc.demote(T, idHex(NEAR), 'beacon-closer') === true);
    check('A precondition: hold armed and the root was seen live', rc.holdFor(T)?.seen === true);
    am.axonRoles.delete(T);                             // role-reaped why:idle, as in the journal
    nb.list = [];                                       // the node left
    clock.t += 10_000;
    await am._onSub(sub(), { isTerminal: true, targetId: SELF });
    check('A: the hold is released', rc.holdFor(T) === null);
    check('A: root-hold-released logged with why held-root-departed',
      logs.some((l) => l.ev === 'pubsub:root-hold-released' && l.ctx?.why === 'held-root-departed'));
    check('A: this node holds the root again', am.axonRoles.get(T)?.isRoot === true);
    check('A: no subscribe was answered undeliverable step-down-hold', undeliv(logs) === 0, `got ${undeliv(logs)}`);
  }

  // ── B. same, role still present: promote() takes the seat ───────────────
  {
    const { rc, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    nb.list = [];
    clock.t += 10_000;
    rc.promote(role, bare, terminal);
    check('B: promote allowed 10 s after the held root left', role.isRoot === true);
    check('B: root-hold-released logged', has(logs, 'root-hold-released'));
  }

  // ── C. GH #58 preserved: never a neighbour -> the hold stands ───────────
  {
    const { am, rc, logs, clock } = makeManager({ selfBig: SELF, neighbors: [] });
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'verify-closer');
    check('C precondition: hold armed, root never seen live', rc.holdFor(T)?.seen === false);
    clock.t += 90_000;
    rc.promote(role, bare, terminal);
    check('C: promote refused 90 s in (the hold stands)', role.isRoot === false);
    check('C: nothing released', !has(logs, 'root-hold-released'));
    am.axonRoles.delete(T);
    await am._onSub(sub(), { isTerminal: true, targetId: SELF });
    check('C: no-role SUB did not birth a root', !am.axonRoles.has(T));
    check('C: answered undeliverable step-down-hold', undeliv(logs) === 1, `got ${undeliv(logs)}`);
    clock.t += am._stepDownHoldMs;
    check('C: the hold still expires on its clock', rc.holdFor(T) === null && has(logs, 'root-hold-expired'));
  }

  // ── D. left our neighbour set but still beaconing -> held; stale -> released
  {
    const { am, rc, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    nb.list = [];
    am._rootBeacons.set(T, { root: idHex(NEAR), at: clock.t, exp: clock.t + 600_000, epoch: 0, verified: false });
    clock.t += 1_000;
    rc.promote(role, bare, terminal);
    check('D: a fresh beacon from the held root keeps the hold', role.isRoot === false && !has(logs, 'root-hold-released'));
    clock.t += Math.ceil(rc._beaconMs * 1.5) + 1;       // past the loose freshness cut
    rc.promote(role, bare, terminal);
    check('D: once that beacon is stale the hold is released', role.isRoot === true && has(logs, 'root-hold-released'));
  }

  // ── E. the accepted-winner hold is never released early ─────────────────
  {
    const { am, rc, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    const r = am.axonRoles.get(T);
    if (!r.merge) r.merge = makeMergeState();            // the real record, so a wrongly allowed promote fails cleanly
    r.merge.acceptedWinner = { id: idHex(NEAR), epoch: 2, at: clock.t, exp: clock.t + am._stepDownHoldMs };
    nb.list = [];
    clock.t += 10_000;
    rc.promote(role, bare, terminal);
    check('E: accepted-winner hold stands though the winner is unreachable', role.isRoot === false);
    check('E: nothing released', !has(logs, 'root-hold-released'));
  }

  // ── F. still a neighbour -> forwarded to it, not released ───────────────
  {
    const { am, rc, routed, logs } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    am.axonRoles.delete(T);
    routed.length = 0;
    await am._onSub(sub(), { isTerminal: true, targetId: SELF });
    check('F: SUB sent pinned to the live held root', routed.some((x) => x.payload?.via?.[0] === idHex(NEAR)));
    check('F: no root born here, nothing released', !am.axonRoles.has(T) && !has(logs, 'root-hold-released'));
  }

  // ── G. a CACHED neighbour with no channel is not `seen` ─────────────────
  // neighbors() names NEAR (synaptome fallback) but no channel to it is open.
  // (Mutant: read `seen` from the neighbour list -> seen true, released early.)
  {
    const { rc, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    nb.live = [];                                       // listed, never an open channel
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    check('G precondition: listed neighbour with no channel is not seen', rc.holdFor(T)?.seen === false);
    nb.list = [OTHER]; nb.live = [OTHER];               // another peer binds: the synaptome fallback ends
    clock.t += 10_000;
    rc.promote(role, bare, terminal);
    check('G: the hold stands when another peer binds (never an open channel)', role.isRoot === false && !has(logs, 'root-hold-released'));
  }

  // ── H. the channel closed but the neighbour list still names the peer ───
  // The release must key on the channel, not the list.
  // (Mutant: guard on the neighbour list -> never released while it is cached.)
  {
    const { rc, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    check('H precondition: seen over an open channel', rc.holdFor(T)?.seen === true);
    nb.live = [];                                       // channel gone; the list still names NEAR
    clock.t += 10_000;
    rc.promote(role, bare, terminal);
    check('H: released though the cached list still names the peer', role.isRoot === true && has(logs, 'root-hold-released'));
  }

  // ── K. the same through the intercept: no forward to a dead cached peer ─
  // Role reaped, bare SUB. The list still names NEAR; its channel is gone.
  // (Mutant: route the hold by the neighbour list -> the SUB is pinned to the
  // dead peer and no root forms here.)
  {
    const { am, rc, routed, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    am.axonRoles.delete(T);
    nb.live = [];                                       // channel gone; the list still names NEAR
    clock.t += 10_000;
    routed.length = 0;
    await am._onSub(sub(), { isTerminal: true, targetId: SELF });
    check('K: no SUB pinned to the dead cached peer', !routed.some((x) => x.payload?.via?.[0] === idHex(NEAR)));
    check('K: released and rooted here', has(logs, 'root-hold-released') && am.axonRoles.get(T)?.isRoot === true);
  }

  // ── L. cached neighbour AND a beacon record (Aster 513ea06e, Orion ebd50f22)
  // The channel is gone. The list still names the root. A beacon record for it
  // is held, as every real beacon-closer demotion leaves one (life BEACON_TTL_MS).
  // The list is not channel evidence, in the hold or in the closer-root defer.
  // (Mutant: liveCloserRoot reads the neighbour list -> at 10 s the SUB is
  // pinned to the dead peer, and at 31 s the hold is not released.)
  {
    const { am, rc, routed, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    const t0 = clock.t;
    am._rootBeacons.set(T, { root: idHex(NEAR), at: t0, exp: t0 + 50_000, epoch: 0, verified: false });
    am.axonRoles.delete(T);
    nb.live = [];                                       // channel gone; the list still names NEAR
    clock.t = t0 + 10_000;                              // beacon FRESH, channel dead
    routed.length = 0;
    await am._onSub(sub(), { isTerminal: true, targetId: SELF });
    check('L @10 s: no SUB pinned to the dead cached peer', !routed.some((x) => x.payload?.via?.[0] === idHex(NEAR)));
    check('L @10 s: the hold stands (fresh beacon) and no root is born', rc.holdFor(T) !== null && !has(logs, 'root-hold-released') && !am.axonRoles.has(T));
    clock.t = t0 + Math.ceil(rc._beaconMs * 1.5) + 1_000;   // aged past the cut, inside its life
    check('L precondition @31 s: the beacon record is aged and still held', am._rootBeacons.get(T)?.exp > clock.t);
    routed.length = 0;
    await am._onSub(sub(), { isTerminal: true, targetId: SELF });
    check('L @31 s: the hold is released', has(logs, 'root-hold-released') && rc.holdFor(T) === null);
    check('L @31 s: the root forms here, nothing pinned to the dead peer', am.axonRoles.get(T)?.isRoot === true && !routed.some((x) => x.payload?.via?.[0] === idHex(NEAR)));
  }
  // The same through promote(), role still present.
  {
    const { am, rc, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    am._rootBeacons.set(T, { root: idHex(NEAR), at: clock.t, exp: clock.t + 50_000, epoch: 0, verified: false });
    nb.live = [];
    clock.t += Math.ceil(rc._beaconMs * 1.5) + 1_000;
    rc.promote(role, bare, terminal);
    check('L: promote allowed (cached neighbour + aged beacon is not a channel)', role.isRoot === true && has(logs, 'root-hold-released'));
  }
  // Same state on an adapter with NO isLive: the list is all there is, the hold stands.
  {
    const { am, rc, logs, clock } = makeManager({ selfBig: SELF, neighbors: [NEAR], withLive: false });
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    am._rootBeacons.set(T, { root: idHex(NEAR), at: clock.t, exp: clock.t + 50_000, epoch: 0, verified: false });
    clock.t += Math.ceil(rc._beaconMs * 1.5) + 1_000;
    rc.promote(role, bare, terminal);
    check('L: with no liveness reader the hold stands', rc.holdFor(T) !== null && role.isRoot === false && !has(logs, 'root-hold-released'));
  }

  // ── M. liveCloserRoot itself, no hold: which evidence each adapter gives ─
  // (Mutant: an adapter with no isLive loses the neighbour list -> the first fails.)
  {
    const mk = (withLive) => {
      const x = makeManager({ selfBig: SELF, neighbors: [NEAR], withLive });
      x.am._rootBeacons.set(T, { root: idHex(NEAR), at: x.clock.t, exp: x.clock.t + 50_000, epoch: 0, verified: false });
      x.clock.t += Math.ceil(x.rc._beaconMs * 1.5) + 1_000;   // aged, inside its life
      return x;
    };
    const legacy = mk(false);
    check('M: no liveness reader, listed neighbour, aged beacon: still the closer live root', legacy.rc.liveCloserRoot(T) === idHex(NEAR));
    const open = mk(true);
    check('M: open channel, aged beacon: the closer live root', open.rc.liveCloserRoot(T) === idHex(NEAR));
    const gone = mk(true); gone.nb.live = [];
    check('M: listed, channel gone, aged beacon: not a live root', gone.rc.liveCloserRoot(T) === null);
  }

  // ── I. an adapter with NO isLive: the early release is off ──────────────
  // (Mutant: treat "cannot know" as "channel gone" -> released early.)
  {
    const { am, rc, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR], withLive: false });
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    check('I precondition: no liveness reader, so never seen', rc.holdFor(T)?.seen === false);
    nb.list = [];
    clock.t += 10_000;
    rc.promote(role, bare, terminal);
    check('I: the hold stands without a liveness reader', role.isRoot === false && !has(logs, 'root-hold-released'));
    clock.t += am._stepDownHoldMs;
    check('I: and still expires on its own clock', rc.holdFor(T) === null && has(logs, 'root-hold-expired'));
  }

  // ── J. ordinary disconnect and redial, the root still beaconing ─────────
  // The channel drops for a few seconds and comes back. A fresh beacon names the
  // root throughout. The hold is never released and no root is born here.
  {
    const { am, rc, routed, logs, clock, nb } = makeManager({ selfBig: SELF, neighbors: [NEAR] });
    const role = rc.become(T, 'sub-terminal');
    rc.demote(T, idHex(NEAR), 'beacon-closer');
    am._rootBeacons.set(T, { root: idHex(NEAR), at: clock.t, exp: clock.t + 600_000, epoch: 0, verified: false });
    nb.list = []; nb.live = [];                         // channel down
    clock.t += 3_000;
    rc.promote(role, bare, terminal);
    check('J: channel down 3 s, beacon fresh: the hold stands', role.isRoot === false && !has(logs, 'root-hold-released'));
    nb.list = [NEAR]; nb.live = null;                   // redial bound
    clock.t += 2_000;
    am.axonRoles.delete(T);
    routed.length = 0;
    await am._onSub(sub(), { isTerminal: true, targetId: SELF });
    check('J: after the redial the SUB goes to the held root', routed.some((x) => x.payload?.via?.[0] === idHex(NEAR)));
    check('J: never released, no root born here', !has(logs, 'root-hold-released') && !am.axonRoles.has(T));
  }

  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
}
main().catch((e) => { console.error(e); process.exit(1); });
