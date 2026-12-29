// =====================================================================
// smoke_boundary1_registry.mjs — REF-1.1 S2/S3 (recut-3): the Boundary-1 (pub/sub
// + DHT control) frame-contract registry TABLE + the shadow-wrap of the 19 routed
// handlers in _registerHandlers.
//
// The tranche contract: the `frameRegistry` construction flag is DEFAULT-OFF; when
// ON the 19 handlers are shadow-wrapped to OBSERVE a decoder-certified snapshot
// beside each handler and emit a trace — never mutating, suppressing, or reordering
// a handler or its arguments. With the runtime shadow flag OFF the handler runs
// verbatim, so flag-off is byte-identical to legacy. Dispatch is NOT migrated.
//
//   T. TABLE: 20 rows (19 frames; INGESTACK signed+legacy) mint + register; the
//      row contract is COMPLETE per row (F2); the correlation model is the recut-3
//      pair algebra (F3): conversation opposite+pairing, IngressRef binds the
//      attempt, signed INGESTACK binds the exact D1 flight+incarnation+signer,
//      REPLICATE binds nothing.
//   W. WIRING: frameRegistry:false builds nothing; true builds the 20-row table
//      and wraps the handlers; INGESTACK carries the typeof-sig discriminator (F4).
//   D. DIFFERENTIAL: the SAME scripted scenario over the SAME node ids is
//      BYTE-IDENTICAL registry-off vs registry-on+flag-on (per-node delivery + root
//      cache/tomb). Flag-on emits traces; flag-OFF emits ZERO (inert wrap). D5:
//      with CERTIFIED frames flowing through the REAL handlers, the outcome is
//      STILL byte-identical AND the registry observes those real frames as BRANDED.
//   R. REAL-HANDLER CERTIFIED SWEEP (F6): a certified representative frame is
//      driven through the ACTUAL registered+wrapped handler of a live node for
//      every one of the 19 wires — forward/no-op, asynchronous, and malformed
//      (schema-invalid / handler-throw) cases — asserting branded observation.
//   E. EVALUATOR SWEEP (retained separately): the standalone reg.wrap evaluator
//      over a dummy handler across all wires + async-pass/reject/sync-throw/
//      schema-invalid, plus the unbranded no-reflection floor.
//
// Run: node test/smoke_boundary1_registry.mjs
// =====================================================================
import { AxonaManager } from '../src/pubsub/AxonaManager.js';
import { buildEnvelope } from '../src/pubsub/envelope.js';
import { buildKill } from '../src/pubsub/kill.js';
import { deriveTopicIdBig } from '../src/pubsub/post.js';
import { createNodeIdentity, createAuthorIdentity } from '../src/identity/index.js';
import { regionCenter } from '../src/utils/region-names.js';
import { buildBoundary1Registry, boundary1Rows, rowDefs } from '../src/pubsub/boundary1Registry.js';
import { setShadowEnabled, frameRegistryCanaryVerdict } from '../src/registry/index.js';
import { certify, certifyBigint } from '../src/registry/snapshotMint.js';
import { encode } from '../src/transport/wire.js';
import { T } from '../src/pubsub/constants.js';
import { sealTestDht } from './lib/testCapability.mjs';

const __LOC = regionCenter('useast');
let passed = 0, failed = 0;
const check = (label, cond, extra = '') => { if (cond) { console.log(`  ✓ ${label}`); passed++; } else { console.log(`  ✗ ${label} ${extra}`); failed++; } };
const idHex = (b) => b.toString(16).padStart(66, '0');

// The 19 wire types _registerHandlers registers (wireHandlers.js).
const WIRED = [T.SUB, T.UNSUB, T.PUB, T.DELIVER, T.ADOPT, T.ADOPTACK, T.MERGE_OFFER, T.REPLAYACK, T.MERGE_CLOSED, T.PULLUP, T.HANDOFFACK, T.REPLAYUP,
  T.HANDOFF, T.REPLICATE, T.KILL, T.INGESTACK, T.RECEIPTPROBE, T.RECEIPTNACK, T.TOUCH, T.PULL,
  T.PULLRESP, T.ROOTBEACON, T.METRICSON, T.TOPIC_TERMINATED, T.REHOME];

// A schema-satisfying representative frame per wire (INGESTACK gets three).
const CERT = {
  [T.SUB]: { topicId: 'aa', subscriberId: 'bb', since: 0 },
  [T.ADOPTACK]: { topicId: 'aa', nonce: 'n1', accepted: [] },
  [T.MERGE_OFFER]: { topicId: 'aa', corr: 'c1', loser: 'll', loserEpoch: 1, hw: 0, lw: 0, count: 0, timing: { version: 1, A: 1, E: 1 } },
  [T.REPLAYACK]: { topicId: 'aa', corr: 'c1', winner: 'ww', winnerEpoch: 1, loser: 'll', loserEpoch: 1, retained: 0, delsActive: 0, hash: 'h', disposition: 'full' },
  [T.MERGE_CLOSED]: { topicId: 'aa', corr: 'c1', winnerEpoch: 1 },
  [T.UNSUB]: { topicId: 'aa', subscriberId: 'bb' },
  [T.PUB]: { topicId: 'aa', json: '{"m":1}', via: 'n0', ackTo: 'n0', attemptId: 'x1', flightNonce: 'fn' },
  [T.KILL]: { topicId: 'aa', kill: { msgId: 'm1', signerPubkey: 'pk' }, ackTo: 'n0', attemptId: 'x1', flightNonce: 'fn' },
  [T.DELIVER]: { topicId: 'aa', from: 'nn', msgs: [] },
  [T.ADOPT]: { topicId: 'aa', parent: 'pp', subs: [] },
  [T.PULLUP]: { topicId: 'aa', sinceHw: 0, parentId: 'pp' },
  [T.HANDOFFACK]: { topicId: 'aa', held: 1, sent: 1 },
  [T.REPLAYUP]: { topicId: 'aa', msgs: [], dels: [] },
  [T.HANDOFF]: { topicId: 'aa', from: 'nn', msgs: [], dels: [] },
  [T.REPLICATE]: { topicId: 'aa', from: 'nn', msgs: [], dels: [] },
  [T.RECEIPTPROBE]: { topicId: 'aa', msgId: 'm1', op: 'PUB' },
  [T.RECEIPTNACK]: { topicId: 'aa', msgId: 'm1', op: 'PUB', reason: 'not-held' },
  [T.TOUCH]: { topicId: 'aa' },
  [T.PULL]: { topicId: 'aa', postHash: 'ph', corrId: 'c1', requesterId: 'r1' },
  [T.PULLRESP]: { corrId: 'c1', json: null, publishTs: 0, requesterId: 'r1' },
  [T.ROOTBEACON]: { root: 'rr', topics: [], epochs: [], beaconId: 'b1', layer: 0 },
  [T.METRICSON]: { topicId: 'aa' },
  [T.TOPIC_TERMINATED]: { topicId: 'aa', from: 'rr', gen: { root: 'rr', epoch: 1 } },
  [T.REHOME]: { topicId: 'aa', from: 'cc', upstream: 'rr' },
};
const IA_SIGNED = { topicId: 'aa', msgId: 'm1', op: 'PUB', epoch: 1, attemptId: 'x1', ackTo: 'n0', flightNonce: 'fn', rootPub: 'rp', purpose: 'ingest', sig: 'sigstr' };
const IA_LEGACY = { topicId: 'aa', msgId: 'm1', op: 'PUB', epoch: 1 };
const certFrame = (obj) => certify(JSON.stringify(obj));

class Fabric {
  constructor({ frameRegistry = false, certifyInTransit = false } = {}) { this.nodes = new Map(); this.queue = []; this.clock = 1_000_000_000_000; this._fr = frameRegistry; this.certifyInTransit = certifyInTransit; }
  addNode(idBig) {
    const handlers = new Map(); const self = this;
    const dht = {
      getSelfId: () => idBig,
      onRoutedMessage: (t, h) => handlers.set(t, h),
      verdictsSupported: false,
      routeMessage: (target, type, payload) => {
        const dest = self._closest(target); if (dest === null) return;
        self.queue.push({ dest, type, payload, meta: { targetId: target, isTerminal: true, hopCount: 1, fromId: idHex(idBig) } });
      },
      findKClosest: async (target, k = 3) => [...self.nodes.entries()].filter(([, n]) => n.alive)
        .map(([id]) => id).sort((a, b) => { const da = a ^ target, db = b ^ target; return da < db ? -1 : da > db ? 1 : 0; }).slice(0, k),
    };
    const am = new AxonaManager({ dht: sealTestDht(dht), now: () => self.clock, renewMs: 60_000, renewFastMs: 5_000, dropMs: 180_000, frameRegistry: self._fr });
    const rec = { id: idBig, am, handlers, alive: true, got: [], dels: [] };
    am.onPubsubDelivery((_t, json, msgId) => { let o = null; try { o = JSON.parse(json); } catch {} if (o && o.deleted) rec.dels.push(o.msgId); else rec.got.push(msgId); });
    this.nodes.set(idBig, rec); return rec;
  }
  _closest(target) { let b = null, bd = null; for (const [id, n] of this.nodes) { if (!n.alive) continue; const d = id ^ target; if (bd === null || d < bd) { bd = d; b = id; } } return b; }
  // In-transit certification (F6): mirror the production transport, which decodes
  // wire bytes and CERTIFIES the frame before handing it to the handler. Certifying
  // here means the REAL wrapped handlers observe branded frames. JSON round-trip is
  // lossless for Boundary-1 payloads (verified: none carry bigints), so the handler
  // sees the same data — branding is inert.
  _wrapPayload(payload) { return this.certifyInTransit ? certFrame(payload) : payload; }
  async settle(cap = 500000) { let i = 0; while (this.queue.length) { if (++i > cap) throw new Error('settle cap'); const j = this.queue.shift(); const n = this.nodes.get(j.dest); if (!n || !n.alive) continue; const h = n.handlers.get(j.type); if (h) await h(this._wrapPayload(j.payload), j.meta); } }
  async tickAll() { for (const n of this.nodes.values()) if (n.alive) await n.am.refreshTick(); await this.settle(); }
}

// A scripted scenario: node0 subscribes, node1 publishes two envelopes, node1 kills
// the first, everything settles. Returns a CANONICAL snapshot of observable outcome
// (per-node delivery + root cache/tomb) plus the aggregate trace list.
async function runScenario({ frameRegistry, shadowOn, certifyInTransit = false }, nodeIds, alice) {
  setShadowEnabled(shadowOn ? true : false);
  const fab = new Fabric({ frameRegistry, certifyInTransit });
  const nodes = nodeIds.map((id) => fab.addNode(id));
  const desc = { region: 'useast', owner: null, name: 'b1-reg', write: 'open' };
  const t = await deriveTopicIdBig(desc);
  nodes[0].am.pubsubSubscribe(t); await fab.settle(); fab.clock += 6000; await fab.tickAll();
  const e1 = await buildEnvelope({ topic: desc, message: { m: 1 }, seq: 1, identity: alice, ts: fab.clock });
  const e2 = await buildEnvelope({ topic: desc, message: { m: 2 }, seq: 2, identity: alice, ts: fab.clock + 1 });
  nodes[1].am.pubsubPublish(t, JSON.stringify(e1)); await fab.settle();
  nodes[1].am.pubsubPublish(t, JSON.stringify(e2)); await fab.settle();
  const kill = await buildKill({ topicId: idHex(t), msgId: e1.msgId, seq: 3, identity: alice });
  nodes[1].am.pubsubKill(t, kill); await fab.settle();
  const rootRec = fab.nodes.get(fab._closest(t));
  const role = rootRec.am.axonRoles.get(t);
  const outcome = {
    nodes: nodes.map((n) => ({ got: [...n.got].sort(), dels: [...n.dels].sort() })),
    rootCache: (role?.cache || []).map((c) => c.msgId).sort(),
    rootTombs: [...(role?.tombstones?.keys() || [])].sort(),
  };
  const traces = [];
  for (const n of nodes) traces.push(...n.am.frameRegistryShadow().traces);
  // Capture the M1c coverage summaries WHILE shadow is still on (observing reflects
  // the live gate). Each node's frameRegistrySummary carries total/covered/unobserved.
  const summaries = nodes.map((n) => n.am.frameRegistrySummary());
  setShadowEnabled(false);
  return { outcome, traces, summaries };
}

async function main() {
  const alice = await createAuthorIdentity();
  const nodeIds = [];
  for (let i = 0; i < 8; i++) nodeIds.push(BigInt('0x' + (await createNodeIdentity(__LOC)).id));

  // ── T. TABLE ────────────────────────────────────────────────────────────────
  const rows = boundary1Rows();
  check('T1. all 26 rows mint (25 frames; INGESTACK signed+legacy; ADOPTACK + MERGE_OFFER + REPLAYACK + MERGE_CLOSED dual-root 4(d); TOPIC_TERMINATED + REHOME Topic Lifetime)', rows.length === 26);
  const reg = buildBoundary1Registry({ enabled: () => false });
  check('T2. registry registers all 26 rows', reg.size() === 26);
  check('T3. wiring covers every registered handler wire type', WIRED.every((w) => reg.wiring.has(w)) && reg.wiring.size === WIRED.length,
    JSON.stringify(WIRED.filter((w) => !reg.wiring.has(w))));
  const iaw = reg.wiring.get(T.INGESTACK);
  check('T4. INGESTACK wiring is type-gated on typeof sig === string (F4)',
    iaw && iaw.variantBy && iaw.variantBy.path === 'sig' && iaw.variantBy.valueType === 'string' && iaw.variantBy.whenPresent === 'signed' && iaw.variantBy.whenAbsent === 'legacy');
  // Read MINTED rows (defineRow normalizes conversation.localKey, correlation.binding, etc.).
  const byType = new Map(); for (const d of rows) byType.set(d.variant ? `${d.type}#${d.variant}` : d.type, d);

  // F2: the row contract is COMPLETE — every applicable descriptor set (value or n/a), never silently null.
  const DESC = ['topicProfile', 'eventIdScheme', 'replayCursorType', 'orderingModel', 'outcome', 'terminalOutcome', 'retry'];
  const missing = [];
  for (const r of rows) for (const d of DESC) if (r[d] == null) missing.push(`${r.type}${r.variant ? '#' + r.variant : ''}.${d}`);
  check('T5. F2: every row declares all 7 descriptors + a retry class (no silent null)', missing.length === 0, missing.join(','));
  const budgeted = rows.every((r) => r.budget && r.budget.maxLeaves != null && r.budget.maxBytes != null);
  check('T6. F2: every row declares an observation budget (maxLeaves + maxBytes)', budgeted);
  const guardsNamed = rows.every((r) => [r.authGuard, r.admissionGuard, r.placementGuard].every((g) => typeof g === 'string' && g.length > 0));
  check('T7. F2: every guard slot is an explicit value or n/a, never empty', guardsNamed);

  // F3: PUB binds the ingress ATTEMPT (IngressRef), not topicId alone.
  const pub = byType.get('pubsub:pub');
  check('T8. F3: PUB is an IngressRef binding the attempt (topicId+attemptId+flightNonce), no msgId idempotency (F5)',
    pub.correlation.kind === 'IngressRef' && pub.correlation.binding.flight.join(',') === 'topicId,attemptId,flightNonce' && pub.idempotency == null);
  // F3: signed INGESTACK is the only LegacyAuthorityRef and binds the exact flight + incarnation + proof signer.
  const iaS = byType.get('pubsub:ingestack#signed');
  check('T9. F3: signed INGESTACK binding = {flight, authority:[epoch], proofSigner:[rootPub]}, all within requires',
    iaS.correlation.kind === 'LegacyAuthorityRef'
    && iaS.correlation.binding.flight.join(',') === 'topicId,msgId,op,attemptId,ackTo,flightNonce'
    && iaS.correlation.binding.authority.join(',') === 'epoch' && iaS.correlation.binding.proofSigner.join(',') === 'rootPub'
    && ['epoch', 'attemptId', 'flightNonce', 'rootPub'].every((f) => iaS.correlation.requires.includes(f)));
  // F3: conversation is a pair algebra with an opposite + a meta-sourced return-identity leg.
  const rep = byType.get('pubsub:replayup');
  check('T10. F3: REPLAYUP is a RESPONSE to pullup; the requester identity is a meta-sourced pairing leg (routing return)',
    rep.conversation.role === 'RESPONSE' && rep.conversation.opposite === 'pubsub:pullup'
    && rep.conversation.pairing.some((p) => p.from === 'meta' && p.remote === 'parentId') && rep.conversation.localKey.join(',') === 'topicId');
  const ha = byType.get('pubsub:handoffack');
  check('T11. F3: HANDOFFACK is a RESPONSE to handoff with a meta-sourced departing-node leg',
    ha.conversation.role === 'RESPONSE' && ha.conversation.opposite === 'pubsub:handoff' && ha.conversation.pairing.some((p) => p.from === 'meta' && p.remote === 'from'));
  // F3: REPLICATE (unsigned cohort spray) binds no authority subject and no conversation.
  const replc = byType.get('pubsub:replicate');
  check('T12. F3: REPLICATE binds no authority subject and no conversation (unsigned cohort spray)',
    replc.correlation == null && replc.conversation == null);
  // F2.2: retry honesty — IDEMPOTENT ⟺ has a dedup key; naturally-idempotent keyless frames are NATURAL; terminals match handler reality.
  check('T13. F2.2: every IDEMPOTENT row has an idempotency key; PULL/PULLUP/REPLAYUP/REPLICATE are NATURAL (keyless)',
    rows.every((r) => r.retry !== 'IDEMPOTENT' || r.idempotency != null)
    && ['pubsub:pull', 'pubsub:pullup', 'pubsub:replayup', 'pubsub:replicate'].every((t) => byType.get(t).retry === 'NATURAL'));
  check('T14. F2.2: terminal labels match the receiving handler, not an overclaim',
    byType.get('pubsub:deliver').terminalOutcome === 'ENTRIES_DELIVERED_AT_MOST_ONCE'
    && byType.get('pubsub:replicate').terminalOutcome === 'REPLICA_UNION_APPLIED'
    && byType.get('pubsub:handoff').terminalOutcome === 'STANDING_STATE_RECEIVED'
    && byType.get('pubsub:handoffack').terminalOutcome === 'ACK_RECEIVED');
  // F3.2: the authority subject models the real relation, not just field presence.
  check('T15. F3.2: signed INGESTACK binds rootPub→root-node-hash; legacy binds meta.fromId (adjacent sender), both as declared relations',
    iaS.correlation.binding.relations && iaS.correlation.binding.relations.some((r) => r.subject === 'rootPub' && r.boundTo.includes('flight'))
    && byType.get('pubsub:ingestack#legacy').correlation.binding.relations.some((r) => r.subject === 'fromId')
    && byType.get('pubsub:ingestack#legacy').projection.meta.includes('fromId'));

  // ── W. WIRING (construction flag) ────────────────────────────────────────────
  const fabOff = new Fabric({ frameRegistry: false }); const nOff = fabOff.addNode(nodeIds[0]);
  check('W1. frameRegistry:false builds no registry', nOff.am.frameRegistryShadow().built === false && nOff.am.frameRegistryShadow().rows === 0);
  const fabOn = new Fabric({ frameRegistry: true }); const nOn = fabOn.addNode(nodeIds[0]);
  const sOn = nOn.am.frameRegistryShadow();
  check('W2. frameRegistry:true builds the 26-row table', sOn.built === true && sOn.rows === 26);
  check('W3. every routed handler is registered (wrapped or not)', WIRED.every((w) => typeof nOn.handlers.get(w) === 'function') && WIRED.every((w) => typeof nOff.handlers.get(w) === 'function'));

  // ── D. DIFFERENTIAL ──────────────────────────────────────────────────────────
  const base = await runScenario({ frameRegistry: false, shadowOn: false }, nodeIds, alice);
  const on = await runScenario({ frameRegistry: true, shadowOn: true }, nodeIds, alice);
  const inert = await runScenario({ frameRegistry: true, shadowOn: false }, nodeIds, alice);
  const certd = await runScenario({ frameRegistry: true, shadowOn: true, certifyInTransit: true }, nodeIds, alice);
  check('D1. registry-on+flag-on outcome is BYTE-IDENTICAL to registry-off',
    JSON.stringify(on.outcome) === JSON.stringify(base.outcome), `\n   off=${JSON.stringify(base.outcome)}\n   on =${JSON.stringify(on.outcome)}`);
  check('D2. scenario is non-trivial (a body was delivered and one was killed)',
    base.outcome.rootTombs.length === 1 && base.outcome.nodes.some((x) => x.got.length > 0));
  // D3 (M1c): flag-on LIVE traffic is now CERTIFIED at the wrap via the mintLive
  // re-encoder — the frames that used to read 'unbranded-source' (the M1 canary
  // finding) are minted from a canonical bigint-faithful re-encode and OBSERVED.
  check('D3. flag-on live traffic emits traces on the pubsub+dht boundary, NONE unbranded (M1c mint covers the live path)',
    on.traces.length > 0 && on.traces.every((r) => r.boundary === 'pubsub+dht')
    && !on.traces.some((r) => Array.isArray(r.faults) && r.faults.includes('unbranded-source')));
  // D3b (M1c live-path regression, the Decision-1 unit): a real routed pubsub frame
  // reaches a certified snapshot and exercises its schema — covered>0, unobserved===0
  // on the observing node — and the canary predicate PASSES over that summary. This
  // is the fix the M1 canary asked for: the live path is no longer 100% unbranded.
  const covd = on.summaries.filter((s) => s.total > 0);
  check('D3b. M1c live path: a node observed frames, all COVERED (covered===total, unobserved===0), schema exercised',
    covd.length > 0 && covd.every((s) => s.unobserved === 0 && s.covered === s.total)
    && on.traces.some((r) => typeof r.type === 'string' && r.type.startsWith('pubsub:') && r.schemaOk === true),
    `\n   summaries=${JSON.stringify(on.summaries.map((s) => ({ t: s.total, c: s.covered, u: s.unobserved })))}`);
  // A clean+live node (total>0, faults===0) must PASS the predicate — proving the
  // M1c coverage gate no longer blocks a covered window (the pre-M1c live path was
  // 100% unobserved → the predicate could never pass on real traffic).
  const cleanLive = covd.filter((s) => s.faults === 0);
  check('D3c. M1c: a clean+live covered summary PASSES frameRegistryCanaryVerdict',
    cleanLive.length > 0 && cleanLive.every((s) => frameRegistryCanaryVerdict(s).pass === true),
    `\n   clean=${cleanLive.length} verdicts=${JSON.stringify(cleanLive.map((s) => frameRegistryCanaryVerdict(s).reasons))}`);
  check('D4. registry-on but flag-OFF is byte-identical AND emits ZERO traces (inert wrap)',
    JSON.stringify(inert.outcome) === JSON.stringify(base.outcome) && inert.traces.length === 0);
  // D5 (F6): certified frames through the REAL handlers stay byte-identical AND are observed as BRANDED.
  const certdBranded = certd.traces.filter((r) => r.registered === true && r.verdict !== 'unobserved');
  check('D5. F6: certify-in-transit scenario is byte-identical AND the real frames are observed BRANDED (not unbranded-source)',
    JSON.stringify(certd.outcome) === JSON.stringify(base.outcome) && certdBranded.length > 0
    && certdBranded.some((r) => typeof r.type === 'string' && r.type.startsWith('pubsub:') && r.schemaOk === true),
    `\n   certd=${JSON.stringify(certd.outcome)}\n   branded=${certdBranded.length}`);

  // ── R. REAL-HANDLER DISPOSITIONS with TYPE-FAITHFUL certified meta (F6) ───────
  // Aster recut-4 F6: the routing meta must be TYPE-FAITHFUL. Handlers compare
  // `meta.targetId !== this.nodeId` against a BIGINT, so a hex-string targetId
  // early-exits and a disposition assertion proves nothing. certifyBigint(encode(…))
  // yields a CERTIFIED meta whose targetId IS the invoked node's bigint id, so a
  // targeted handler actually runs. node0 is set up as the topic root+subscriber so
  // its handlers have real state to act on. We assert REAL route/verdict outcomes
  // per representative class — forward/route, targeted-consumed vs early-exit,
  // no-op, reject, async — plus the F2.1 2 KiB case and the F3.1 three-valued
  // conversation observed over a real meta leg.
  {
    setShadowEnabled(true);
    const fab = new Fabric({ frameRegistry: true });
    const added = [nodeIds[0], nodeIds[1], nodeIds[2]];
    for (const id of added) fab.addNode(id);            // routing targets so a forward actually enqueues
    const desc = { region: 'useast', owner: null, name: 'b1-real', write: 'open' };
    const t = await deriveTopicIdBig(desc);
    const T_HEX = idHex(t);
    // DETERMINISTIC ROOT (Aster recut-5 F6): node ids are RANDOM per run, so the
    // actual topic terminus is fab._closest(t), NOT nodeIds[0]. recut-5 hardcoded
    // node0 as "root" — true only ~2/3 of runs — so R2d's schema-invalid PUB was
    // sometimes driven at a NON-root, where the live handler correctly REROUTES it
    // onward (routed:true) BEFORE any ingress validation, failing the assertion
    // (Aster measured three 40/40, two 39/40). Drive the real handlers on the node
    // that IS the root, and prove it with an isRoot precondition (fail loud, not flaky).
    const rootBig = fab._closest(t);
    const node = fab.nodes.get(rootBig);
    const others = added.filter((id) => id !== rootBig);   // exactly two genuine non-root peers (forward/ack targets)
    const FROM = others[1];                                 // publisher/forwarder for the ack-target assertion
    const N1 = idHex(others[0]), N2 = idHex(FROM);
    node.am.pubsubSubscribe(t); await fab.settle(); fab.clock += 6000; await node.am.refreshTick(); await fab.settle();
    const rootRole = node.am.axonRoles.get(t);
    check('R0. F6 determinism precondition: the driven node IS the actual topic root (fab._closest(t).isRoot)', !!rootRole && rootRole.isRoot === true);
    const ev = await buildEnvelope({ topic: desc, message: { m: 1 }, seq: 1, identity: alice, ts: fab.clock });
    const MSG = ev.msgId;
    // TYPE-FAITHFUL certified routing meta: bigint targetId = the invoked node (the ROOT); fromId = a non-root peer (the publisher).
    const certMeta = () => certifyBigint(encode({ targetId: rootBig, fromId: FROM, isTerminal: true, hopCount: 1 }));
    // The wrong meta Aster flagged: hex-string targetId, uncertified — handlers early-exit and the meta side is unobservable.
    const wrongMeta = () => ({ targetId: N1, fromId: N2, isTerminal: true, hopCount: 1 });

    const VALID = {
      [T.SUB]: { topicId: T_HEX, subscriberId: N2, since: 0, latest: 0, hw: 0, lw: 0 },
      [T.UNSUB]: { topicId: T_HEX, subscriberId: N2 },
      [T.PUB]: { topicId: T_HEX, json: JSON.stringify(ev), via: N1, ackTo: N1, attemptId: 'x1', flightNonce: 'fn' },
      [T.KILL]: { topicId: T_HEX, kill: { msgId: MSG, signerPubkey: 'pk' }, ackTo: N1, attemptId: 'x1', flightNonce: 'fn' },
      [T.DELIVER]: { topicId: T_HEX, from: N2, msgs: [ev] },
      [T.ADOPT]: { topicId: T_HEX, parent: N2, subs: [] },
      [T.ADOPTACK]: { topicId: T_HEX, nonce: 'n1', accepted: [] },
      [T.MERGE_OFFER]: { topicId: T_HEX, corr: 'c1', loser: N2, loserEpoch: 1, hw: 0, lw: 0, count: 0, timing: { version: 1, A: 1, E: 1 } },
      [T.REPLAYACK]: { topicId: T_HEX, corr: 'c1', winner: N2, winnerEpoch: 1, loser: N2, loserEpoch: 1, retained: 0, delsActive: 0, hash: 'h', disposition: 'full' },
      [T.MERGE_CLOSED]: { topicId: T_HEX, corr: 'c1', winnerEpoch: 1 },
      [T.PULLUP]: { topicId: T_HEX, sinceHw: 0, parentId: N2 },
      [T.HANDOFFACK]: { topicId: T_HEX, held: 1, sent: 1 },
      [T.REPLAYUP]: { topicId: T_HEX, msgs: [], dels: [] },
      [T.HANDOFF]: { topicId: T_HEX, from: N2, msgs: [], dels: [] },
      [T.REPLICATE]: { topicId: T_HEX, from: N2, msgs: [], dels: [] },
      [T.RECEIPTPROBE]: { topicId: T_HEX, msgId: MSG, op: 'PUB' },
      [T.RECEIPTNACK]: { topicId: T_HEX, msgId: MSG, op: 'PUB', reason: 'not-held' },
      [T.TOUCH]: { topicId: T_HEX },
      [T.PULL]: { topicId: T_HEX, postHash: MSG, corrId: 'c1', requesterId: N2 },
      [T.PULLRESP]: { corrId: 'c1', json: null, publishTs: 0, requesterId: N2 },
      [T.ROOTBEACON]: { root: N2, topics: [T_HEX], epochs: [1], beaconId: 'b1', layer: 0 },
      [T.METRICSON]: { topicId: T_HEX },
      [T.TOPIC_TERMINATED]: { topicId: T_HEX, from: N2, gen: { root: N2, epoch: 1 } },
      [T.REHOME]: { topicId: T_HEX, from: N2, upstream: N2 },
    };
    const driveReal = async (wire, frame, meta) => {
      const traces0 = node.am.frameRegistryShadow().traces.length;
      const q0 = fab.queue.length;
      let threw = false;
      try { await node.handlers.get(wire)(certFrame(frame), meta); } catch { threw = true; }
      const traces = node.am.frameRegistryShadow().traces;
      // F6 (Aster recut-5): assert on the EMITTED wire+target, not only queue-length growth.
      const emitted = fab.queue.slice(q0).map((j) => ({ type: j.type, target: j.meta?.targetId }));
      return { rec: traces[traces.length - 1], grew: traces.length > traces0, routed: fab.queue.length > q0, emitted, threw };
    };

    // R1 — coverage: VALID certified frames + TYPE-FAITHFUL meta through the real handlers → branded + schemaOk.
    let ok = 0, n = 0; const miss = [];
    for (const wire of WIRED) {
      const frames = wire === T.INGESTACK
        ? [{ ...IA_SIGNED, topicId: T_HEX, msgId: MSG }, { ...IA_LEGACY, topicId: T_HEX, msgId: MSG }]
        : [VALID[wire]];
      for (const f of frames) {
        n++;
        const { rec, grew } = await driveReal(wire, f, certMeta());
        if (grew && rec && rec.registered === true && rec.schemaOk === true) ok++;
        else miss.push(`${String(wire)}:${JSON.stringify(rec)}`);
      }
    }
    check(`R1. F6: all ${n} VALID certified frames (+type-faithful meta) through REAL handlers observed branded + schemaOk`, ok === n, `\n   ${miss.slice(0, 4).join('\n   ')}`);

    // R2 — representative REAL dispositions (measured), with type-faithful meta so handlers actually run.
    const rPub = await driveReal(T.PUB, VALID[T.PUB], certMeta());
    check('R2a. route/emit: a VALID PUB at the root INGESTS and EMITS an INGESTACK to the publisher (fromId) — asserted on emitted wire + target, not queue length',
      rPub.rec.registered === true && rPub.rec.schemaOk === true && !rPub.threw
      && rPub.emitted.some((e) => e.type === T.INGESTACK && e.target === FROM));
    const rPullReal = await driveReal(T.PULLUP, VALID[T.PULLUP], certMeta());
    const rPullWrong = await driveReal(T.PULLUP, VALID[T.PULLUP], wrongMeta());
    check('R2b. targeted: PULLUP CONSUMES under type-faithful meta but EARLY-EXITS (passed) under a hex-string/uncertified meta (Aster F6 repro)',
      rPullReal.rec.verdict === 'consumed' && rPullWrong.rec.verdict === 'passed');
    const rTouch = await driveReal(T.TOUCH, VALID[T.TOUCH], certMeta());
    check('R2c. no-op: the deprecated TOUCH handler CONSUMES without routing or throwing', rTouch.rec.verdict === 'consumed' && !rTouch.routed && !rTouch.threw);
    const rBad = await driveReal(T.PUB, { topicId: T_HEX }, certMeta());   // no json → fails root-ingress JSON.parse
    check('R2d. reject: a schema-invalid PUB at the ROOT is branded schemaOk=false with a schema fault, is NOT forwarded (no PUB emitted) and produces NO ingest-ack (parse-drop at ingress, deterministic now the driven node is the root)',
      rBad.rec.registered === true && rBad.rec.schemaOk === false && (rBad.rec.faults || []).some((f) => f.startsWith('schema:'))
      && !rBad.emitted.some((e) => e.type === T.PUB) && !rBad.emitted.some((e) => e.type === T.INGESTACK));
    check('R2e. async: the async PUB handler return is observed as an inert object verdict (no settlement observation, F1)', rPub.rec.verdict === 'object');

    // R3 (F2.1) — a 2 KiB legitimate json PUB (well under the 15 KiB reliable-publish limit) is present-but-truncated, NOT malformed.
    const bigJson = `{"m":"${'x'.repeat(2048)}"}`;
    const rBig = await driveReal(T.PUB, { topicId: T_HEX, json: bigJson, via: N1, ackTo: N1, attemptId: 'x1', flightNonce: 'fn' }, certMeta());
    check('R3. F2.1: a 2 KiB legitimate json PUB is schemaOk:true + truncated:true (present-but-bounded, not malformed)',
      rBig.rec.registered === true && rBig.rec.schemaOk === true && rBig.rec.truncated === true);

    // R4 (F3.1) — three-valued conversationPresent over REPLAYUP's meta-sourced requester leg.
    const rUnknown = await driveReal(T.REPLAYUP, VALID[T.REPLAYUP], wrongMeta());   // uncertified meta → meta leg unobservable
    check('R4a. F3.1: REPLAYUP + uncertified meta → conversationPresent UNKNOWN (never present from topicId alone)',
      rUnknown.rec.conversationPresent === 'unknown');
    const rKnown = await driveReal(T.REPLAYUP, VALID[T.REPLAYUP], certMeta());       // type-faithful certified meta carries targetId
    check('R4b. F3.1: REPLAYUP + type-faithful certified meta (targetId present) → conversationPresent true (both legs observed)',
      rKnown.rec.conversationPresent === true);
    const rFalse = await driveReal(T.REPLAYUP, { msgs: [], dels: [] }, certMeta());   // missing payload topicId leg
    check('R4c. F3.1: REPLAYUP missing its payload leg → conversationPresent false', rFalse.rec.conversationPresent === false);

    setShadowEnabled(false);
  }

  // ── E. STANDALONE EVALUATOR SWEEP (retained separately, per Aster) ────────────
  {
    setShadowEnabled(true);
    const tr = [];
    const reg2 = buildBoundary1Registry({ enabled: () => true, sink: (rec) => tr.push(rec) });
    const wrapFor = (wire, handler) => { const w = reg2.wiring.get(wire); return reg2.wrap(w.type, handler, w.variantBy ? { variantBy: w.variantBy } : {}); };

    // E1 — evaluator over a dummy handler: every non-variant wire observed registered+schemaOk, verdict preserved.
    let ok = 0, n = 0; const miss = [];
    for (const wire of WIRED) {
      if (wire === T.INGESTACK) continue;
      n++; tr.length = 0;
      wrapFor(wire, () => undefined).call({}, certFrame(CERT[wire]), {});
      const r = tr[0];
      if (tr.length === 1 && r.type === reg2.wiring.get(wire).type && r.registered === true && r.schemaOk === true && r.verdict === 'passed' && r.faults == null) ok++;
      else miss.push(`${String(wire)}:${JSON.stringify(r)}`);
    }
    check(`E1. standalone evaluator: all ${n} non-variant wires observed registered+schemaOk, verdict preserved`, ok === n, `\n   ${miss.join('\n   ')}`);

    // E1b — OPTIONAL declared paths (Republish v0.4; Aster fcd22fb2). `refreshReq` on PUB and `ts`, `opId`, `ackTo`,
    // `flightNonce`, `attemptId` on RECEIPTPROBE are declared and typed, NOT required. A frame without them, with
    // them, and with one of the wrong type; the handler's verdict is preserved in every case.
    {
      const obs = (wire, frame) => { tr.length = 0; const v = wrapFor(wire, () => 'consumed').call({}, certFrame(frame), {}); return { r: tr[0], v }; };
      const clean = (x) => x.r && x.r.registered === true && x.r.schemaOk === true && x.r.faults == null && x.v === 'consumed';
      const pub = CERT[T.PUB], probe = CERT[T.RECEIPTPROBE];
      // v0.7: the optional path on PUB is the author's signed request, `refreshReq`; three of its leaves are declared.
      const rq = { kind: 'axona/refresh/1', topicId: 'a'.repeat(66), msgId: 'b'.repeat(64), pubTs: 1, pubSeq: 1, opId: 'c'.repeat(32), ts: 2, signerPubkey: 'd'.repeat(64), signature: 'ed25519:' + 'e'.repeat(128) };
      check('E1b. PUB without refreshReq: clean', clean(obs(T.PUB, pub)));
      check('E1b. PUB with a refreshReq: clean', clean(obs(T.PUB, { ...pub, refreshReq: rq })));
      { const x = obs(T.PUB, { ...pub, refreshReq: { ...rq, opId: 7 } }); check('E1b. PUB with a refreshReq leaf of the wrong type: schema fails as type-mismatch, verdict preserved', x.r.schemaOk === false && x.r.schemaCode === 'type-mismatch' && x.v === 'consumed', JSON.stringify(x.r)); }
      check('E1b. RECEIPTPROBE with none of the optional four: clean', clean(obs(T.RECEIPTPROBE, probe)));
      check('E1b. RECEIPTPROBE with ts alone: clean', clean(obs(T.RECEIPTPROBE, { ...probe, ts: 1798480000000 })));
      check('E1b. RECEIPTPROBE with the routing tuple alone: clean', clean(obs(T.RECEIPTPROBE, { ...probe, ackTo: 'n0', flightNonce: 'fn', attemptId: 'x1' })));
      check('E1b. RECEIPTPROBE with all four: clean', clean(obs(T.RECEIPTPROBE, { ...probe, ts: 1798480000000, ackTo: 'n0', flightNonce: 'fn', attemptId: 'x1' })));
      { const x = obs(T.RECEIPTPROBE, { ...probe, ts: 'late' }); check('E1b. RECEIPTPROBE with ts of the wrong type: type-mismatch, verdict preserved', x.r.schemaOk === false && x.r.schemaCode === 'type-mismatch' && x.v === 'consumed', JSON.stringify(x.r)); }
    }

    // E2 — INGESTACK variant discriminator: signed / legacy / numeric-sig → signed / legacy / legacy (F4).
    const drive = (frame) => { tr.length = 0; wrapFor(T.INGESTACK, () => undefined).call({}, certFrame(frame), {}); return tr[0]; };
    const rS = drive(IA_SIGNED), rL = drive(IA_LEGACY), rN = drive({ ...IA_SIGNED, sig: 123 });
    check('E2. INGESTACK signed/legacy/numeric-sig → signed/legacy/legacy (typeof-sig gate)',
      rS.variant === 'signed' && rL.variant === 'legacy' && rN.variant === 'legacy', `\n   ${rS.variant}/${rL.variant}/${rN.variant}`);

    // E3 — async handler: the returned Promise is passed through UNTOUCHED; the sync verdict is inert 'object'
    //      (S1 F1: the generic core never awaits/observes settlement, never suppresses unhandledRejection).
    tr.length = 0;
    const pPass = Promise.resolve(7);
    const retA = wrapFor(T.SUB, () => pPass).call({}, certFrame(CERT[T.SUB]), {});
    check('E3. async handler: returned Promise passed through by identity; inert sync verdict, no settlement observation',
      retA === pPass && tr.length === 1 && tr[0].verdict === 'object');
    // E4 — a rejecting Promise return is NOT marked handled (unhandledRejection stays the caller's concern).
    tr.length = 0;
    const pRej = Promise.reject(new Error('nack'));
    const retR = wrapFor(T.SUB, () => pRej).call({}, certFrame(CERT[T.SUB]), {});
    let caught = false; try { await retR; } catch { caught = true; }
    check('E4. rejecting Promise: same object returned, verdict inert object, caller still owns the rejection', retR === pRej && caught && tr[0].verdict === 'object');

    // E5 — synchronous throw: rethrown to the caller; verdict threw.
    tr.length = 0;
    let sthrew = false; try { wrapFor(T.SUB, () => { throw new Error('boom'); }).call({}, certFrame(CERT[T.SUB]), {}); } catch { sthrew = true; }
    check('E5. sync throw: rethrown to caller AND verdict threw emitted', sthrew && tr.length === 1 && tr[0].verdict === 'threw');

    // E6 — schema-invalid: registered, schemaOk=false, handler still ran.
    tr.length = 0;
    wrapFor(T.SUB, () => undefined).call({}, certFrame({ topicId: 'aa' }), {});
    check('E6. schema-invalid certified frame: registered, schemaOk=false, schema fault, handler ran',
      tr.length === 1 && tr[0].registered === true && tr[0].schemaOk === false && (tr[0].faults || []).some((f) => f.startsWith('schema:')));

    // E7 — the unbranded floor: an uncertified LIVE frame is never reflected on.
    tr.length = 0;
    const retU = wrapFor(T.SUB, () => 'handle').call({}, { topicId: 'aa', subscriberId: 'bb' }, {});
    check('E7. uncertified live frame: handler verbatim + unbranded-source (no reflection)',
      retU === 'handle' && tr.length === 1 && tr[0].verdict === 'unobserved' && (tr[0].faults || []).includes('unbranded-source'));

    setShadowEnabled(false);
  }

  console.log(`\nResult: ${passed} passed, ${failed} failed`);
  process.exit(failed === 0 ? 0 : 1);
}
main().catch((err) => { console.error('smoke threw:', err?.stack || err); process.exit(2); });
