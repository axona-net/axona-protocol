// topicStore.js — the TOPIC STORE (refactor Phase 2).
//
// One implementation of per-topic storage semantics: the bounded cache
// (count+byte caps, TTL expiry), the tombstone set and its authorization
// rule, the migrated-deletion wire shape (every cache migration carries
// dels — invariant I-8), the exactly-once app-delivery LRU, and the
// since-floor bookkeeping. Methods are mixed into AxonaManager.prototype
// (`this` is the manager); state lives on the manager façade.

import {
  T, RENEW_MS, RENEW_FAST_MS, RENEW_BACKOFF, DROP_MS, ROOT_CLAIM_MS,
  ROOT_REPLICAS, BACKUP_EVICT_MS, CACHE_MAX, CACHE_BYTES, MAX_DIRECT,
  DELEGATE_BATCH, MAX_VIA, VIA_HOP_BUDGET, TTL_MS, APP_DEDUP_MAX,
  PENDING_PUB_TTL_MS, PENDING_PUB_MAX_TRIES, COLD_BURST_TRIES,
  CATCHUP_WAIT_MS, CATCHUP_MAX_ATTEMPTS, CATCHUP_MAX_DEFERS, CATCHUP_HINT_MIN_MS, CATCHUP_RETRY_MS, SNAP_PROXY_TTL_MS, SNAP_PROXY_MAX,
  COLD_BURST_INTERVAL_MS, COLD_BURST_SLOW_TRIES, COLD_BURST_SLOW_INTERVAL_MS,
  COLD_PEER_THRESHOLD, FIRST_PUBLISH_RESEND_MS, REPLAY_CHUNK_BYTES,
  FUTURE_TOLERANCE_MS, BEACON_MS, BEACON_TTL_MS, BEACON_SEEN_MS,
  ROOT_VERIFY_FIRST_MS, ROOT_VERIFY_MS, ROOT_VERIFY_BATCH, METRICS_LEASE_MS,
  METRICS_PUB_MS, METRICS_COALESCE_MS,
} from './constants.js';
import { idHex, idBig, lc, isHexId } from './ids.js';
import { isMetricTopicName } from './metrics.js';
import { deriveTopicIdBig } from './post.js';
import { verifyKill } from './kill.js';
import { refreshLater, refreshBytes } from './refresh.js';
import { canonical } from './post.js';

// 4.131.0: is author stamp (ts, seq) strictly AFTER (bTs, bSeq) on ONE author's
// clock? AxonaPeer draws pub and kill seq from one monotone _nextPubSeq while ts
// stays Date.now(), so a same-millisecond pair is ordered by seq (Orion RAK-3).
export function authorAfter(aTs, aSeq, bTs, bSeq) {
  if (!Number.isFinite(aTs) || !Number.isFinite(bTs)) return false;
  if (aTs !== bTs) return aTs > bTs;
  return Number.isFinite(aSeq) && Number.isFinite(bSeq) && bSeq > 0 && aSeq > bSeq;
}

export const topicStoreMethods = {
  // ── cache ────────────────────────────────────────────────────────────
  // RETURNS true when the entry committed, false when refused at the cut
  // (dual-root packet 4(d)): `cut` is the caller's entry-time capture
  // ({role0, gen0}, _cutCapture) and the check runs here, synchronously,
  // immediately before the write; a gated role refuses with or without a
  // capture. Callers that pass no cut (the relay DELIVER path) are checked
  // against the gate alone.
  _cachePush(role, entry, cut = null) {
    if (!this._cutHolds(role, cut)) {
      this._log('info', 'cut-refused', { topic: idHex(role.topicId).slice(0, 12), at: 'cachePush', msgId: String(entry?.msgId).slice(0, 12), gated: !!role.merge?.gate, gen: role.gen | 0, gen0: cut ? cut.gen0 : null });
      return false;
    }
    // LATEST-ONLY (4.119.0): a metric topic carries one live value; every older
    // snapshot is superseded the moment a newer one exists. A body older than the
    // newest held is not cached at all (the cache is in ARRIVAL order, so a late
    // replay of an old snapshot must not displace a newer one).
    if (role.latestOnly === true) {
      let newest = null;
      for (const e of role.cache) if (!newest || e.publishTs > newest.publishTs) newest = e;
      // superseded on arrival. 4.174.0: say so. The value is truthy, so a caller
      // that only asks "refused?" is unchanged; the merge ack uses it to count
      // this body as covered by the newer one held (see _mergeIngestFrame).
      if (newest && (entry.publishTs ?? 0) <= newest.publishTs) return 'superseded';
    }
    entry.bytes = (entry.json ? entry.json.length : 0) + 80 + refreshBytes(entry.req);   // a kept request is part of what the entry costs
    if (Number.isFinite(entry.holdTs)) role.holdBound = true;                              // its 24 hours run from holdTs (_expireCache)
    role.cache.push(entry);
    role.cacheIds.add(entry.msgId);
    // 4.160.0 REPLICATE DELTA (Orion RD-0, RD-4): EVERY body enters the cache
    // here, whichever path brought it: this root's own publish, a stamped import
    // (merge, replay-up, handoff) or a DELIVER, which is unverified and cached in
    // arrival order. A replica stamp at or above this body's stamp no longer
    // proves that replica holds everything up to it, because a delta carries only
    // stamps ABOVE the replica's. In steady state a root's own publish is stamped
    // above every stamp it has recorded and removes none.
    if (this._replicateDelta) this._replicaHwBelow(role, entry.publishTs ?? 0);
    role.cacheBytes += entry.bytes;
    // ADVISORY throughput: one distinct message just entered the cache. Callers
    // gate on cacheIds (dedup) before _cachePush, so this counts each message
    // once per holder; monotonic (eviction below never decrements it). Surfaced
    // as metrics().publishes, maxed across the cohort.
    role.publishes = (role.publishes || 0) + 1;
    // PINS (dual-root 4(d)): a pinned entry is never evicted by the caps. The
    // eviction loop takes the OLDEST UNPINNED entry; with nothing unpinned it
    // stops (the admission arithmetic guarantees pins plus reserve fit).
    // CUSTODY (4.159.0): a child's export after a completion nobody closed is
    // kept from the caps the same way, and from nothing else: it expires.
    const pins = role.merge?.pins;
    const custody = role.merge?.custody;
    const held = (id) => !!((pins && pins.has(id)) || (custody && custody.has(id)));
    let guard = role.cache.length + 1;
    while ((role.cache.length > this._cacheMax || role.cacheBytes > this._cacheBytes) && guard-- > 0) {
      let i = 0;
      if ((pins && pins.size) || (custody && custody.size)) { while (i < role.cache.length && held(role.cache[i].msgId)) i++; if (i >= role.cache.length) break; }
      const old = role.cache.splice(i, 1)[0];
      if (!old) break;
      role.cacheIds.delete(old.msgId);
      role.cacheBytes -= old.bytes;
      role.replicaChain = null;                                          // 4.160.0: a body left under the caps; this node no longer vouches for the prefix
      if (this._tombAuthority) this._taObserveEvict(role, old.msgId);   // Phase 3 shadow: keep body mirror in step (no-op flag-off)
    }
    // LATEST-ONLY: the entry just pushed is the newest held (checked above), so
    // every other UNPINNED entry goes. Pins (dual-root 4(d)) are exempt as they
    // are from the caps; this also trims history held from before the role knew
    // it was a metric topic.
    this._latestOnlyTrim(role);
    // NOTE: the body OBSERVE is NOT here — a cache write is not a local
    // verification, and _cachePush is also reached from the relay _onDeliver path
    // (unverified). Body observation is driven from the verified ingress
    // (_ingestPublish / _ingestStamped) with a cache-survival guard.
    return true;
  },

  // LATEST-ONLY TRIM (4.174.0, factored out of _cachePush). On a metric role,
  // keep the NEWEST entry and every entry a merge round pins or holds in
  // custody; drop the rest. Called after a cache push and when a round's pins
  // are rebuilt, so a cache that grew while pins held it shrinks back at once
  // (Orion 2febed42).
  _latestOnlyTrim(role) {
    if (role?.latestOnly !== true || role.cache.length <= 1) return;
    const pins = role.merge?.pins;
    const custody = role.merge?.custody;
    let newest = 0;
    for (let i = 1; i < role.cache.length; i++) if ((role.cache[i].publishTs ?? 0) > (role.cache[newest].publishTs ?? 0)) newest = i;
    for (let i = role.cache.length - 1; i >= 0; i--) {
      if (i === newest) continue;
      const old = role.cache[i];
      if ((pins && pins.has(old.msgId)) || (custody && custody.has(old.msgId))) continue;
      role.cache.splice(i, 1);
      if (i < newest) newest--;
      role.cacheIds.delete(old.msgId);
      role.cacheBytes -= old.bytes;
      if (this._tombAuthority) this._taObserveEvict(role, old.msgId);
    }
  },

  // Decide ONCE per role whether it holds a metric topic (axona:metric:<id>),
  // from a descriptor already BOUND to role.topicId by the caller (the topic id
  // is a hash of the name, so a verified binding proves the name). Never decided
  // from an unbound body: a forged metric name on an ordinary topic would
  // otherwise erase that topic's history at this holder.
  _noteMetricRole(role, desc) {
    if (!role || role.latestOnly !== undefined) return;
    role.latestOnly = isMetricTopicName(desc?.name);
  },

  // 4.174.0 (Orion 34331633 1B): a LEAF reader holds no role, so the relay's
  // latest-only gate never runs and an older snapshot reaching it (an
  // out-of-order DELIVER, a stale root's replay) went to the app. Decided ONCE
  // per subscription, from a body whose descriptor DERIVES to this topic id:
  // the id is a hash of the name, so the binding proves the name, as at a role.
  // The answer lives ON THE SUBSCRIPTION RECORD (Aster 127b0715): it goes with
  // unsubscribe and with any re-subscribe, and holds nothing for a topic this
  // node no longer reads. Returns true, false, or undefined while undecided.
  async _leafLatestOnly(topicBig, json) {
    const sub = this.mySubscriptions.get(topicBig);
    if (!sub) return undefined;
    if (sub.latestOnly !== undefined) return sub.latestOnly;
    let lo;
    try {
      const d = JSON.parse(json)?.topic;
      if (d && await deriveTopicIdBig({ region: d.region, owner: d.owner, name: d.name, write: d.write }) === topicBig) lo = isMetricTopicName(d.name);
    } catch { /* undecided: delivered as an ordinary topic until a bound body arrives */ }
    // The await above can outlive the subscription: record only on the SAME
    // record that asked, and answer undecided if it is gone or replaced.
    if (this.mySubscriptions.get(topicBig) !== sub) return undefined;
    if (lo !== undefined) sub.latestOnly = lo;
    return lo;
  },

  _expireCache(role, now) {
    // PINS (dual-root 4(d)): pinned entries are exempt from expiry for the
    // round's life, whatever this node's clock says; the cache is ordered by
    // stamp, so a pinned head is skipped and expiry continues behind it.
    const pins = role.merge?.pins;
    let i = 0;
    // r6 stage B: an entry adopted in a merge is ORDERED by this root's stamp and
    // HELD by `holdTs`, the stamp the previous root gave that publication. Its 24
    // hours run from holdTs: a merge does not renew a hold.
    const born = (e) => (Number.isFinite(e.holdTs) ? e.holdTs : e.publishTs);
    const drop = (j) => {
      const old = role.cache.splice(j, 1)[0];
      role.cacheIds.delete(old.msgId);
      role.cacheBytes -= old.bytes;
      role.merge?.custody?.delete(old.msgId);                           // custody ends at this node's own TTL
      if (this._tombAuthority) this._taObserveEvict(role, old.msgId);   // Phase 3 shadow (no-op flag-off)
    };
    while (i < role.cache.length && (now - born(role.cache[i])) > TTL_MS) {
      if (pins && pins.has(role.cache[i].msgId)) { i++; continue; }
      drop(i);
    }
    // The loop above stops at the first young entry. An adopted entry can sit
    // BEHIND one with an older bound, so while any is held the rest is walked too.
    if (role.holdBound) {
      let any = false;
      for (let j = i; j < role.cache.length; ) {
        const e = role.cache[j];
        if (!Number.isFinite(e.holdTs)) { j++; continue; }
        if ((now - e.holdTs) > TTL_MS && !(pins && pins.has(e.msgId))) { drop(j); continue; }
        any = true; j++;
      }
      if (!any && !role.cache.some((e) => Number.isFinite(e.holdTs))) role.holdBound = false;
    }
    if (this._tombAuthority) this._taReclaim();                          // Phase 3 shadow: reclaim + retry (no-op flag-off)
  },

  // Tombstone expiry (from refreshTick). PINS (dual-root 4(d)): a pinned
  // tombstone — a manifest entry at W for a round's life, or a loser's
  // pinned export — is exempt until the pin releases.
  _expireTombstones(role, now) {
    const pins = role.merge?.pins;
    for (const [msgId, t] of role.tombstones) {
      if ((t?.exp ?? 0) <= now && !(pins && pins.has(msgId))) role.tombstones.delete(msgId);
    }
    // CUSTODY (4.159.0): an id this node no longer holds as body or tombstone
    // is not custody of anything. Runs before _expireCache in the tick, so a
    // body that expires this tick leaves the set there.
    const custody = role.merge?.custody;
    if (custody && custody.size) for (const id of custody) if (!role.cacheIds.has(id) && !role.tombstones.has(id)) custody.delete(id);
    if (role.superseded) for (const [msgId, s] of role.superseded) if ((s?.exp ?? 0) <= now) role.superseded.delete(msgId);   // 4.131.0: swept with the tombstones (Orion e47eb97c)
  },

  // The entry a reader is given as "the newest". The cache is in ARRIVAL order,
  // so for an ordinary topic that is the last entry, as before. 4.174.0 (Orion
  // 34331633): a latest-only cache may hold an OLDER snapshot that a merge round
  // pins or custody keeps; it is kept for the round, and never served as
  // current. There the newest is the highest stamp.
  _newestEntry(role) {
    if (!role || !role.cache.length) return null;
    if (role.latestOnly !== true) return role.cache[role.cache.length - 1];
    let n = role.cache[0];
    for (const e of role.cache) if ((e.publishTs ?? 0) > (n.publishTs ?? 0)) n = e;
    return n;
  },

  // My cache high-water = the newest stamp I hold (or have emitted, as root).
  _highWater(role) {
    return Math.max(role.lastTs || 0, this._newestEntry(role)?.publishTs ?? 0);
  },

  // My cache low-water = the OLDEST stamp I hold; 0 when empty. Advertised on
  // SUB beside hw so a root can see a child holding strictly-OLDER history —
  // the post-transition split half that sits below the root's hw and is
  // invisible to the hw rule (the cold-attach "exactly half the timeline"
  // replay class).
  _lowWater(role) {
    return role.cache.length ? role.cache[0].publishTs : 0;
  },

  // A target message arriving (publish / replay / fan-out) for which we hold a
  // tombstone: SUPPRESS it iff the kill was authorized by the message's own author
  // — this is where a PROVISIONAL kill (accepted before we held the target) is
  // enforced. A signer MISMATCH (or an unsigned/anonymous target a signed kill
  // can't own) means the kill was forged or unauthorized → REVOKE the tombstone
  // and accept the message. Returns true to drop the message.
  _tombstoned(role, msgId, json, stampTs = null) {
    const v = this._tombstoneVerdict(role, msgId, json, stampTs, { stampTrusted: true });   // legacy direct callers (fences) vouch for the stamp
    if (v && v.kind !== 'suppress') this._tombstoneCommit(role, msgId, v);
    return v?.kind === 'suppress';
  },

  // 4.131.0 (Aster 61bad8a8 R1/R2): the DECISION, with no side effect. Returns
  // null (no tombstone), {kind:'suppress'}, {kind:'revoke'} (signer mismatch:
  // the kill was forged/unauthorized) or {kind:'supersede'} (a same-author
  // republication newer than the kill). Callers commit a revoke/supersede with
  // _tombstoneCommit ONLY once the body is admitted and cached, and on an
  // unverified path only after verifyEnvelope: a refused or forged write must
  // leave the tombstone standing.
  //
  // Supersede compares two stamps from ONE clock:
  //   a root-stamped copy (replay, fan-out): its publishTs against killTs,
  //     both from the root's monotone stamp. A pre-kill copy is lower.
  //   a fresh write at the root (no stamp yet): the envelope (ts, seq) against
  //     the kill's own signed (ts, seq), both from the author's clock.
  // Anything else (no stamp, no author kill ts) stays dead.
  _tombstoneVerdict(role, msgId, json, stampTs = null, { stampTrusted = false } = {}) {
    if (!role) return null;
    const tomb = role.tombstones.get(msgId);
    if (!tomb) return null;
    if (!tomb.signer) return { kind: 'suppress', tomb };              // signer-less tombstone (defensive)
    let author = null, sentTs = null, sentSeq = null;
    try { const e = JSON.parse(json); author = e?.signerPubkey ?? null; sentTs = e?.ts; sentSeq = e?.seq; } catch { /* */ }
    // 4.131.0 (Orion KP-1 vs the S2 upgrade): a tombstone keeps the signer it was
    // installed with and records verified kill proofs from OTHER signers as claims.
    // Only the body proves authorship (msgId binds the publisher), so the body
    // decides: its author must be the tombstone's signer or a verified claimant.
    // Neither a foreign valid kill nor a poisoned carrier signer can re-attribute it.
    const claim = (author && lc(author) !== lc(tomb.signer)) ? tomb.claims?.get(lc(author)) : null;
    if (!author || (lc(author) !== lc(tomb.signer) && !claim)) return { kind: 'revoke', tomb };
    // The kill's own signed (ts, seq), where this node knows it: authorTs at the
    // root that verified it, or a retained verified proof. A stamp is the
    // sender's word (DELIVER, REPLAYUP carry an unsigned publishTs), so where
    // the author's kill time is known a copy must ALSO be after it on the
    // author's clock: a validly signed pre-kill body replayed with a forged
    // stamp stays dead (Orion e47eb97c).
    const aTs = claim ? claim.ts : (Number.isFinite(tomb.authorTs) ? tomb.authorTs : (Number.isFinite(tomb.kill?.ts) ? tomb.kill.ts : null));
    const aSeq = claim ? claim.seq : (Number.isFinite(tomb.authorTs) ? tomb.authorSeq : tomb.kill?.seq);
    let after = false;
    // Where the author's kill time is NOT known here (every node but the verifying
    // root, while tombstoneAuth proof carriage is off by default), a stamp may
    // lift the kill only when the CALLER vouches for it: an accepted
    // current-generation DELIVER from this node's upstream (armed). REPLAYUP,
    // REPLICATE, handoff and unarmed DELIVER re-send old data and keep the
    // tombstone, as 4.130.0 did (Aster d165d9ce: a promoted backup must not
    // resurrect a pre-kill body on a claimed stamp).
    if (Number.isFinite(stampTs)) after = Number.isFinite(tomb.killTs) && stampTs > tomb.killTs && (aTs === null ? stampTrusted === true : authorAfter(sentTs, sentSeq, aTs, aSeq));
    else if (aTs !== null) after = authorAfter(sentTs, sentSeq, aTs, aSeq);
    if (after) return { kind: 'supersede', tomb, stampTs, sentTs, aTs, aSeq, author: lc(author) };
    // Orion P2: a proof-less node that refuses a NEWER stamp it cannot vouch for
    // did not "hold" that body; say so, so a transfer's accounting stays honest.
    const unvouchedNewer = aTs === null && Number.isFinite(stampTs) && Number.isFinite(tomb.killTs) && stampTs > tomb.killTs;
    const base = { kind: 'suppress', tomb, ...(claim ? { viaClaim: claim, author: lc(author), stampTs } : {}) };
    return unvouchedNewer ? { ...base, unvouchedNewer: true } : base;
  },

  // Orion CL-4: a VERIFIED body suppressed through a claim has proved its author
  // owns that claim. Promote it: the claimant becomes the tombstone's signer and
  // its kill the tombstone's proof; the other claims are cleared (the author is
  // now known), which also frees a cap a Sybil flood filled.
  _promoteClaim(role, msgId, v) {
    if (!role || !v?.viaClaim || role.tombstones.get(msgId) !== v.tomb) return false;
    const tomb = v.tomb;
    tomb.signer = v.author; tomb.kill = v.viaClaim; tomb.claims = new Map();
    delete tomb.authorTs; delete tomb.authorSeq;
    // Orion CL-5a: the promoted kill must reach nodes holding the body, so its
    // stamp moves past that body (a root takes a fresh stamp and seq slot; a
    // non-root moves past the stamp it was shown) and it is re-fanned.
    if (role.isRoot) { const ts = Math.max(role.lastTs + 1, this._now(), Number.isFinite(v.stampTs) ? v.stampTs + 1 : 0); role.lastTs = ts; tomb.killTs = ts; tomb.seq = ++role.seq; }
    else if (Number.isFinite(v.stampTs)) tomb.killTs = Math.max(tomb.killTs ?? 0, v.stampTs + 1);
    this._log?.('info', 'tombstone-claim-promoted', { msgId: String(msgId).slice(0, 12), killTs: tomb.killTs });
    try {
      this._fanout?.(role, { del: true, msgId, killTs: tomb.killTs, signer: tomb.signer, publishTs: tomb.killTs, seq: tomb.seq, kill: tomb.kill }, null);
      if (role.isRoot && this._rootReplicas) { const bridge = (typeof this.dht?.bridgeId === 'function') ? this.dht.bridgeId() : null; this._replicateRole?.(role.topicId, role, bridge, this._now())?.catch?.(() => {}); }
    } catch { /* fan-out is best-effort; the renewal replay re-sends every live tombstone */ }
    return true;
  },

  // Commit a verdict. Re-checks that the tombstone is the one the verdict saw.
  _tombstoneCommit(role, msgId, v) {
    if (!role || !v || role.tombstones.get(msgId) !== v.tomb) return false;
    if (v.kind === 'revoke') { role.tombstones.delete(msgId); return true; }
    if (v.kind !== 'supersede') return false;
    const tomb = v.tomb;
    // Remember the superseded kill's signed (ts, seq) so a RE-SENT copy of that
    // kill cannot retract the republication (Orion RAK-1a). Kill against kill,
    // one author clock; bounded by the tombstone's own expiry.
    // Orion P4: the author's kill time comes from authorTs OR a retained verified
    // proof, exactly as _tombstoneVerdict reads it.
    const aTs = Number.isFinite(v.aTs) ? v.aTs : (Number.isFinite(tomb.authorTs) ? tomb.authorTs : (Number.isFinite(tomb.kill?.ts) ? tomb.kill.ts : null));
    const aSeq = Number.isFinite(v.aTs) ? v.aSeq : (Number.isFinite(tomb.authorTs) ? tomb.authorSeq : tomb.kill?.seq);
    if (aTs !== null) {
      const sup = (role.superseded ??= new Map());
      sup.delete(msgId);
      sup.set(msgId, { authorTs: aTs, authorSeq: aSeq, exp: tomb.exp, ...(v.author ? { signer: v.author } : {}) });   // Orion CL-3: whose republication superseded it
      if (sup.size > 4096) sup.delete(sup.keys().next().value);
    }
    role.tombstones.delete(msgId);
    this._log?.('info', 'tombstone-superseded', { msgId: String(msgId).slice(0, 12), stampTs: v.stampTs, sentTs: v.sentTs, killTs: tomb.killTs, authorTs: tomb.authorTs ?? null });
    return true;
  },

  // ── singleton-root replication (warm backup roots) ───────────────────
  // The N reachable neighbours XOR-closest to a topic — its natural successors and
  // therefore the right backup roots (whoever routing re-converges on if the root
  // leaves). Excludes self and the bridge (signaling infra, never a root).
  // The active (non-expired) tombstones as a wire-shaped `dels` array. Every cache
  // MIGRATION (replicate, pull-up/replay-up, graceful handoff) must carry these
  // alongside `msgs`: a node that adopts cached history without the matching tombstones
  // would resurrect a killed message and serve it to a late joiner (the kill-leak class).
  // 4.131.0 SIGNED-KILL PROOF CARRIAGE: verify + BIND a propagated proof to its
  // carrier before anything may retain or re-fan it. Bound = the proof names the
  // carrier's msgId, this topic, and a signer equal to the carrier's. A proof whose
  // canonical bytes equal the one this node already holds was verified when it was
  // retained, so a renewal re-send costs no signature check; any altered field
  // (ts, seq, msgId...) changes the bytes and is verified afresh. Returns the
  // proof, or null (the caller strips it). Observes into the shadow if built.
  async _verifyKillProof(role, topicBig, marker) {
    try {
      const k = marker && marker.kill;
      if (!k || typeof k.msgId !== 'string' || k.msgId !== marker.msgId) return null;
      let bound = false; try { bound = k.topicId != null && idBig(k.topicId) === topicBig; } catch { bound = false; }
      if (!bound || marker.signer == null) return null;
      // A proof is bound to ITS carrier signer here. Whether it becomes the
      // tombstone's proof or only a claim is _applyKill's decision (Orion KP-1):
      // a foreign signer's valid kill never re-attributes a tombstone.
      const cur = role?.tombstones?.get(marker.msgId);
      const held = (cur?.kill && lc(cur.kill.signerPubkey) === lc(marker.signer)) ? cur.kill : cur?.claims?.get(lc(marker.signer));
      if (held && canonical(held) === canonical(k)) return lc(marker.signer) === lc(held.signerPubkey) ? held : null;   // Aster fbfd8256: the shortcut binds the carrier signer too
      const v = await verifyKill(k);
      if (!v.ok || lc(marker.signer) !== lc(v.signerPubkey)) return null;
      if (this._tombAuthority) { try { this._taObserveKill(topicBig, k, v.signerPubkey); } catch { /* shadow never throws into the hot path */ } }
      return k;
    } catch { return null; }
  },

  // Verify the claims a marker carries: each a separate signed kill of THIS msgId
  // on THIS topic, its own signer. Returns the verified subset (cap 4).
  async _verifyKillClaims(role, topicBig, marker) {
    const out = [];
    for (const k of (Array.isArray(marker?.claims) ? marker.claims.slice(0, 4) : [])) {
      const v = await this._verifyKillProof(role, topicBig, { msgId: marker.msgId, signer: k?.signerPubkey ?? null, kill: k });
      if (v) out.push(v);
    }
    return out;
  },

  _activeDels(role) {
    const now = this._now();
    const dels = [];
    for (const [tgt, tomb] of (role?.tombstones ?? [])) {
      if ((tomb?.exp ?? 0) > now) dels.push({ del: true, msgId: tgt, killTs: tomb.killTs, signer: tomb.signer ?? null, seq: tomb.seq, publishTs: tomb.killTs, ...(this._killProofs && tomb.kill ? { kill: tomb.kill } : {}), ...(this._killProofs && tomb.claims?.size ? { claims: [...tomb.claims.values()] } : {}) });
    }
    return dels;
  },

  // Apply a batch of migrated tombstones BEFORE ingesting the migrated bodies, so a
  // killed message in the same batch is suppressed (not briefly fanned/delivered then
  // retracted). Shared by the replay-up and handoff receive paths.
  // RETURNS true when every entry committed, false at the FIRST refusal at the
  // cut (dual-root packet 4(d)): the transfer's entry-time `cut` is passed to
  // every _applyKill and nothing is captured after the proof await; a refusal
  // stops the batch so no later entry commits behind the export.
  async _applyDels(role, topicBig, dels, cut = null, genTag = null) {
    for (const d of (Array.isArray(dels) ? dels : [])) {
      if (d && d.msgId) {
        // Verify + BIND any propagated proof (topicId+msgId+signer) BEFORE _applyKill
        // may retain or re-fan it (Aster Phase-3 blocker b, B1). A proof that fails
        // local verifyKill or does not bind is STRIPPED, so the tombstone migrates
        // WITHOUT an unverified/cross-carrier proof. Awaited so verification completes
        // before retention; a verified proof also observes into the shadow authority.
        let dd = d;
        if (this._killProofs && d.kill && !(await this._verifyKillProof(role, topicBig, d))) { const { kill, ...rest } = d; dd = rest; }
        else if (!this._killProofs && d.kill) { const { kill, ...rest } = d; dd = rest; }
        if (dd.claims) { const { claims, ...rest } = dd; dd = this._killProofs ? { ...rest, claims: await this._verifyKillClaims(role, topicBig, dd) } : rest; }
        if (this._applyKill(role, topicBig, dd, cut, genTag) === false) return false;
      }
    }
    return true;
  },

  // ── app delivery (exactly-once) ──────────────────────────────────────
  _deliverToApp(topicBig, json, msgId, publishTs, seq, req = null) {
    if (!this.mySubscriptions.has(topicBig)) return;   // pure relay stores+forwards, doesn't consume
    const key = topicBig.toString(16) + ':' + msgId;
    // 4.131.0 (Orion RAK-2): exactly-once PER PUBLICATION. A republished body
    // (same msgId) whose root stamp is above the kill this app already saw is a
    // new publication: clear the kill record and deliver. A body at or below
    // that kill is a late pre-kill copy and stays dropped. Values are root
    // stamps; a legacy `true` carries none and keeps the old exactly-once.
    const killKey = topicBig.toString(16) + ':kill:' + msgId;
    const killedAt = this._appDelivered.get(killKey);
    // REFRESH (Republish v0.3): exactly-once per PUBLICATION, and a publication
    // is identified by the publisher's SIGNED time. A copy of a delivered id
    // whose signed time is later is a refresh and is delivered. The ROOT's stamp
    // is not the test: two roots in a split stamp one envelope twice, and that
    // is one publication.
    let signedTs = NaN;
    try { const t = JSON.parse(json)?.ts; if (typeof t === 'number') signedTs = t; } catch { /* opaque body: never a refresh */ }
    // ONE record per delivered id (Orion 7b015b48): the root stamp and the signed
    // time sit in the same entry, so they are evicted and reset TOGETHER. Kept
    // apart, the signed time could leave first and a refresh would then read as
    // a duplicate and be dropped.
    const prevSigned = this._appDelivered.get(key)?.signed;
    if (this._appDelivered.has(key)) {
      // A KILL STILL WINS (fence_kill_claims_state APPb): a later publication
      // whose root stamp is at or below a kill this app has seen is a delayed
      // copy of something already retracted, however late its signed time.
      const underKill = Number.isFinite(killedAt) && Number.isFinite(publishTs) && publishTs <= killedAt;
      // v0.7: a second delivery of a delivered id is a REFRESH, and a refresh is a
      // request the caller verified, later than the one this app last saw. A later
      // signed time alone is a retry.
      const refreshed = !underKill && !!req && refreshLater(this._appDelivered.get(key)?.req || null, req);
      if (!refreshed && !(Number.isFinite(killedAt) && Number.isFinite(publishTs) && publishTs > killedAt)) return;   // exactly-once
    } else if (Number.isFinite(killedAt) && Number.isFinite(publishTs) && publishTs <= killedAt) {
      return;                                          // pre-kill copy after its kill
    }
    if (killedAt !== undefined) this._appDelivered.delete(killKey);   // Orion RAK-APP(a): a passing body is a new publication; its kill record goes
    const prevReq = this._appDelivered.get(key)?.req || null;   // the request this app last saw for the id, kept across the re-insert
    this._appDelivered.delete(key);                    // re-insert at the LRU tail
    this._appDelivered.set(key, { ts: Number.isFinite(publishTs) ? publishTs : true, signed: signedTs, ...((req && refreshLater(prevReq, req)) ? { req: { ts: req.ts, opId: req.opId } } : (prevReq ? { req: prevReq } : {})) });
    if (this._appDelivered.size > APP_DEDUP_MAX) this._appDelivered.delete(this._appDelivered.keys().next().value);
    const prev = this._lastSeenTsByTopic.get(topicBig) || 0;
    if (publishTs > prev && !this._catchUp?.has(topicBig)) this._lastSeenTsByTopic.set(topicBig, publishTs);   // v0.10: FROZEN while a catch-up is open
    this._confirmPending(topicBig, msgId, req?.opId);   // a subscribed publisher saw its own msg → stop retrying (a pending refresh: only by its own opId)
    if (this._deliveryCallback) {
      this._latStage(msgId, 'deliver:app');
      try { this._deliveryCallback(topicBig, json, msgId, publishTs, seq); }
      catch (e) { this._log('warn', 'delivery-callback-threw', { err: e?.message }); }
      this._latStage(msgId, 'deliver:cb');
    }
  },

  // Deliver a kill to the local app (exactly-once, keyed distinctly from the
  // target's own delivery) and advance our since-floor to the kill's stamp so a
  // renewal stops re-pulling it once seen — while a MISSED kill (since still below
  // killTs) is re-pulled and self-heals.
  _deliverKillToApp(topicBig, target, killTs, seq) {
    if (!this.mySubscriptions.has(topicBig)) return;   // pure relay stores+forwards, doesn't consume
    const prev = this._lastSeenTsByTopic.get(topicBig) || 0;
    if (killTs > prev && !this._catchUp?.has(topicBig)) this._lastSeenTsByTopic.set(topicBig, killTs);   // v0.10: frozen, as above
    const key = topicBig.toString(16) + ':kill:' + target;
    if (this._appDelivered.has(key)) {                 // exactly-once (per publication: _deliverToApp clears it on a republish)
      const prevKill = this._appDelivered.get(key);    // Orion RAK-APP(b): a NEWER kill advances the record, so a delayed body below it stays dropped
      if (Number.isFinite(killTs) && (!Number.isFinite(prevKill) || killTs > prevKill)) this._appDelivered.set(key, killTs);
      return;
    }
    // 4.131.0 (Orion RAK-2): a kill stamped at or below the body this app holds
    // retracts an EARLIER publication of the same msgId, not this one.
    const heldRec = this._appDelivered.get(topicBig.toString(16) + ':' + target);
    const heldAt = (heldRec && typeof heldRec === 'object') ? heldRec.ts : heldRec;   // a body record is { ts, signed }
    if (Number.isFinite(heldAt) && Number.isFinite(killTs) && killTs <= heldAt) return;
    this._appDelivered.set(key, Number.isFinite(killTs) ? killTs : true);
    if (this._appDelivered.size > APP_DEDUP_MAX) this._appDelivered.delete(this._appDelivered.keys().next().value);
    // A kill retracts a message the app is holding. If this app NEVER received the body
    // (a since:'all' joiner that arrived after the kill — the killed body is spliced from
    // cache and never replayed), there is nothing to retract: delivering a spurious
    // "deleted" event for a message it never saw is noise. Record the tombstone + advance
    // the floor (above) so we converge and suppress the body if it ever arrives, but only
    // CALL BACK when the body was actually delivered to this app. (Now reliably reproduced
    // once cohort anti-entropy made tombstone propagation dependable.)
    const bodyKey = topicBig.toString(16) + ':' + target;
    if (!this._appDelivered.has(bodyKey)) return;      // never had the body → nothing to retract
    if (this._deliveryCallback) {
      try { this._deliveryCallback(topicBig, JSON.stringify({ deleted: true, msgId: target, topic: null }), target, killTs, seq); }
      catch (e) { this._log('warn', 'delete-callback-threw', { err: e?.message }); }
    }
  },

  // The `since` to renew with: max of our cache high-water (relay), last app
  // delivery, and the seeded subscription floor.
  _sinceFor(topicBig) {
    const role = this.axonRoles.get(topicBig);
    const relay = this._newestEntry(role)?.publishTs ?? 0;
    const seen  = this._lastSeenTsByTopic.get(topicBig);
    const sub   = this.mySubscriptions.get(topicBig)?.since;
    return Math.max(relay, Number.isFinite(seen) ? seen : 0, Number.isFinite(sub) ? sub : 0);
  },


  // ── READER CATCH-UP (Republish v0.10; David 2026-12-30 "Keep the API simple") ──
  // A reader keeps ONE number per topic: the highest root stamp it has seen. It
  // is one root's clock. When the reader's root changes, what the new root
  // stamped BELOW that number is never asked for. So on a change of root the
  // number is frozen, the reader asks the new root for a numbered snapshot of
  // everything it retains, and the number moves only when every part is in.
  // The application sees ordinary rows and nothing else: the delivery record
  // drops what it already has. All of this is internal.

  // The reader's number: what it has seen, or what the application handed sub().
  _catchUpCursor(topicBig) {
    const seen = this._lastSeenTsByTopic.get(topicBig);
    const sub  = this.mySubscriptions.get(topicBig)?.since;
    return Math.max(Number.isFinite(seen) ? seen : 0, Number.isFinite(sub) ? sub : 0);
  },
  _catchUpDelayDraw() {
    const [lo, hi] = this._catchUpDelay;
    return lo + Math.floor(Math.random() * Math.max(0, hi - lo));
  },
  // Called where an ACCEPTED deliver updates the attachment, with the previous
  // generation still in hand. A change of ROOT under a number above zero opens
  // a catch-up (an empty deliver counts; a relay role is not required). A
  // second change while one is open abandons the snapshot in flight and starts
  // again, keeping the number the FIRST one froze. A commit to the SAME root
  // while the topic is incomplete buys one more attempt.
  _catchUpOnAttach(topicBig, prevGen, gen, v) {
    if (!gen) return;
    this._catchUpSeeRoot(topicBig, gen.root, prevGen ? prevGen.root : null, v === 'commit');
  },
  // r16: the SAME question put by a deliver that is data only. A reader pinned
  // to a child gets no nonce-bearing answer to a renewal that has nothing new
  // (attachEcho is off by default), so its attachment record keeps the old
  // root for as long as that lasts. The parent it is attached to names the
  // generation on every frame it sends. That is enough to ASK; it changes no
  // attachment. Only the attached parent is heard.
  _catchUpOnData(topicBig, gen, fromHex) {
    // r17 (Aster 4c464f28): a HINT. It schedules a check and nothing else.
    //  - While a catch-up is open it is not heard at all: the record in
    //    flight, its attempts, its deferrals and its parts are untouched. The
    //    parent names its generation on every frame, so nothing is lost.
    //  - At most one hint per topic per CATCHUP_HINT_MIN_MS is acted on (the
    //    reader's own budget): old and new frames interleaved cannot make it
    //    ask twice.
    //  - What it opens is marked `hinted`. The answer to its request comes
    //    through the ESTABLISHED attachment with a nonce; the root THAT names
    //    is the root, and the record is corrected to it without being reset.
    const a = this._attach.get(topicBig);
    if (!gen || !gen.root || !a || !a.gen || a.from !== fromHex) return;
    if (!this.mySubscriptions.has(topicBig) || this._catchUp.has(topicBig)) return;
    const known = this._catchUpRoot.get(topicBig) ?? a.gen.root;
    if (known === gen.root) return;
    const now = this._now();
    const last = this._catchUpHintAt.get(topicBig);
    if (last !== undefined && now - last < CATCHUP_HINT_MIN_MS) { this._catchUpStats.hintsHeld++; return; }
    if (!(this._catchUpCursor(topicBig) > 0)) return;
    this._catchUpHintAt.set(topicBig, now);
    this._catchUpOpen(topicBig, gen.root, null, true);
  },
  _catchUpOpen(topicBig, root, cu, hinted) {
    const now = this._now();
    const frozen = cu ? cu.frozen : this._catchUpCursor(topicBig);
    this._catchUp.set(topicBig, { transition: (cu ? cu.transition : 0) + 1, root, hinted: !!hinted, frozen, state: 'waiting', dueAt: now + this._catchUpDelayDraw(), attempts: 0, defers: 0, snapId: null, ask: false, parts: null, of: 0, hw: null, askedAt: 0, since: cu ? cu.since : now });
    this._catchUpStats.started++;
    this._log('info', 'reader-catch-up-start', { topic: idHex(topicBig).slice(0, 12), transition: (cu ? cu.transition : 0) + 1, frozen, hinted: !!hinted });
  },
  // An attachment decision (a nonce-bearing answer) names `root`.
  _catchUpSeeRoot(topicBig, root, prevRoot, commit) {
    if (!this.mySubscriptions.has(topicBig) || !root) return;
    const cu = this._catchUp.get(topicBig);
    const now = this._now();
    if (cu && cu.hinted) {                             // the check a hint scheduled is answered: the attachment says which root
      cu.hinted = false;
      if (cu.root !== root) { this._log('info', 'reader-catch-up-hint-corrected', { topic: idHex(topicBig).slice(0, 12) }); cu.root = root; }
      return;
    }
    const known = cu ? cu.root : (this._catchUpRoot.get(topicBig) ?? prevRoot);
    if (known && known !== root) {
      if (!cu && !(this._catchUpCursor(topicBig) > 0)) { this._catchUpRoot.set(topicBig, root); return; }
      this._catchUpOpen(topicBig, root, cu, false);
      return;
    }
    if (cu && cu.state === 'incomplete' && commit) this._catchUpRearm(cu, now);
  },
  _catchUpRearm(cu, now) {
    cu.state = 'waiting'; cu.attempts = CATCHUP_MAX_ATTEMPTS - 1; cu.defers = 0; cu.dueAt = now + this._catchUpDelayDraw();
  },
  // The snapshot id for the SUB about to leave, ONCE per attempt, or null.
  _catchUpTakeAsk(topicBig, nonce = null) {
    const cu = this._catchUp.get(topicBig);
    if (!cu || !cu.ask) return null;
    cu.ask = false; cu.askNonce = nonce;
    return cu.snapId;
  },
  // The answer to THIS request (its attachment nonce) came with no snapshot
  // number. A server on this kernel numbers every answer to such a request,
  // "later" included; so the server is an earlier kernel. It took the request
  // as an ordinary SUB from zero and replayed what it retains, unnumbered:
  // the reader has what arrived and cannot know it is everything. Asking
  // again buys another full replay and can never complete, so it is NOT
  // asked again: one warn, counted as failed, the catch-up closed and the
  // number left where it was, as that kernel leaves it.
  _catchUpUnnumbered(topicBig, nonce) {
    const cu = this._catchUp.get(topicBig);
    if (!cu || cu.state !== 'asked' || !nonce || nonce !== cu.askNonce) return;
    this._catchUp.delete(topicBig); this._catchUpRoot.set(topicBig, cu.root);
    this._catchUpStats.failed++;
    this._log('warn', 'reader-catch-up-incomplete', { topic: idHex(topicBig).slice(0, 12), transition: cu.transition, attempts: cu.attempts, frozen: cu.frozen, why: 'server-unnumbered' });
  },
  _catchUpTick(now) {
    this._revalidateTick(now);
    for (const [topicBig, cu] of this._catchUp) {
      if (!this.mySubscriptions.has(topicBig)) { this._catchUp.delete(topicBig); this._catchUpRoot.delete(topicBig); this._catchUpHintAt.delete(topicBig); continue; }   // no longer a reader: nothing to catch up
      // r17: INCOMPLETE does not wait on an attachment answer that may never
      // come (a renewal with nothing new is not answered). One more attempt
      // every CATCHUP_RETRY_MS.
      if (cu.state === 'incomplete' && now - (cu.incompleteAt ?? now) >= CATCHUP_RETRY_MS) this._catchUpRearm(cu, now);
      if (cu.state === 'waiting' && now >= cu.dueAt) {
        const b = new Uint8Array(8); globalThis.crypto.getRandomValues(b);
        cu.snapId = Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
        cu.parts = new Set(); cu.of = 0; cu.hw = null; cu.state = 'asked'; cu.askedAt = now; cu.attempts++; cu.ask = true;
        this._sendSubscribe(topicBig);
        if (cu.ask) cu.ask = false;                    // the SUB did not leave (no route): the attempt is spent and timed out below
      } else if (cu.state === 'asked' && now - cu.askedAt >= CATCHUP_WAIT_MS * (2 ** (cu.attempts - 1))) {
        if (cu.attempts >= CATCHUP_MAX_ATTEMPTS) {
          // INCOMPLETE, and kept: the number stays frozen, and frozen fetches nothing. The next attachment asks again.
          cu.state = 'incomplete'; cu.incompleteAt = this._now(); cu.snapId = null; cu.parts = null;
          this._catchUpStats.failed++;
          this._log('warn', 'reader-catch-up-incomplete', { topic: idHex(topicBig).slice(0, 12), transition: cu.transition, attempts: cu.attempts, frozen: cu.frozen });
        } else {
          cu.state = 'waiting'; cu.snapId = null; cu.parts = null; cu.dueAt = now + this._catchUpDelayDraw();
        }
      }
    }
  },
  // One frame of a numbered snapshot, AFTER its rows were handled. Only the
  // snapshot this reader asked for, for the transition that is open, counts.
  // Every part in: the number moves to the snapshot's high water, which may be
  // LOWER than the frozen one (the new root's clock), and the catch-up closes.
  _catchUpPart(topicBig, snap) {
    const cu = this._catchUp.get(topicBig);
    if (!cu || cu.state !== 'asked' || !snap || typeof snap !== 'object' || snap.id !== cu.snapId) return;
    if (snap.via === true) return;                     // a child passed the request up; the root's frames follow, or the attempt times out
    if (snap.legacy === true) { cu.askNonce = cu.askNonce || '-'; this._catchUpUnnumbered(topicBig, cu.askNonce); return; }   // a child found an earlier kernel above it
    if (snap.busy === true) {
      // The root is over its snapshot budget and said so. Not a lost attempt:
      // wait a fresh random time and ask again, a bounded number of times.
      cu.attempts--; cu.defers++; cu.snapId = null; cu.parts = null;
      if (cu.defers > CATCHUP_MAX_DEFERS) {
        cu.state = 'incomplete'; cu.incompleteAt = this._now(); cu.attempts = CATCHUP_MAX_ATTEMPTS;
        this._catchUpStats.failed++;
        this._log('warn', 'reader-catch-up-incomplete', { topic: idHex(topicBig).slice(0, 12), transition: cu.transition, attempts: cu.attempts, defers: cu.defers, frozen: cu.frozen });
      } else { cu.state = 'waiting'; cu.dueAt = this._now() + this._catchUpDelayDraw(); }
      return;
    }
    const { part, of, hw } = snap;
    if (!Number.isInteger(part) || !Number.isInteger(of) || of < 1 || of > 4096 || part < 1 || part > of || !Number.isFinite(hw) || hw < 0) return;
    // One snapshot has ONE count and ONE high water (Aster 9048bd49). A frame
    // that disagrees with the first means the snapshot is not one cut: nothing
    // of it completes, and the attempt is spent and retried.
    if ((cu.of && cu.of !== of) || (cu.hw !== undefined && cu.hw !== null && cu.hw !== hw)) {
      this._log('info', 'reader-catch-up-inconsistent', { topic: idHex(topicBig).slice(0, 12), of: [cu.of, of], hw: [cu.hw, hw] });
      cu.state = 'waiting'; cu.snapId = null; cu.parts = null; cu.of = 0; cu.hw = null; cu.dueAt = this._now() + this._catchUpDelayDraw();
      if (cu.attempts >= CATCHUP_MAX_ATTEMPTS) {
        cu.state = 'incomplete'; cu.incompleteAt = this._now();
        this._catchUpStats.failed++;
        this._log('warn', 'reader-catch-up-incomplete', { topic: idHex(topicBig).slice(0, 12), transition: cu.transition, attempts: cu.attempts, frozen: cu.frozen, why: 'inconsistent' });
      }
      return;
    }
    cu.of = of; cu.hw = hw; cu.parts.add(part);
    if (cu.parts.size < of) return;
    this._catchUp.delete(topicBig); this._catchUpRoot.set(topicBig, cu.root);
    this._lastSeenTsByTopic.set(topicBig, hw);
    const sub = this.mySubscriptions.get(topicBig);
    if (sub && Number.isFinite(sub.since) && sub.since > hw) sub.since = hw;   // _sinceFor takes a max: the application's old stamp must not hold the number up
    this._catchUpStats.completed++;
    this._log('info', 'reader-catch-up-complete', { topic: idHex(topicBig).slice(0, 12), transition: cu.transition, parts: of, hw, frozen: cu.frozen, lowered: hw < cu.frozen, attempts: cu.attempts, defers: cu.defers });
  },

  // ── r16: a CHILD passes a snapshot request up (Aster 9048bd49) ──
  // role.snapProxy: snapshot id -> { to, at, sent, nonce }. Bounded in size
  // and age. The request goes up in this role's own SUB, one id per SUB.
  _snapProxyAdd(role, id, subHex) {
    if (!role.snapProxy) role.snapProxy = new Map();
    const now = this._now();
    for (const [k, v] of role.snapProxy) if (now - v.at > SNAP_PROXY_TTL_MS) role.snapProxy.delete(k);
    while (role.snapProxy.size >= SNAP_PROXY_MAX) role.snapProxy.delete(role.snapProxy.keys().next().value);
    role.snapProxy.set(id, { to: subHex, at: now, sent: false, nonce: null });
    this._snapStats.proxied++;
    this._sendSubscribe(role.topicId);
  },
  _snapProxyTakeAsk(topicBig, nonce = null) {
    const role = this.axonRoles.get(topicBig);
    if (!role || role.isRoot || !role.snapProxy) return null;
    for (const [id, v] of role.snapProxy) if (!v.sent) { v.sent = true; v.nonce = nonce; return id; }
    return null;
  },
  // A numbered frame from above whose id a reader below asked for: passed
  // down as it came, entries and numbers untouched. The cut is the root's.
  _snapForward(topicBig, payload) {
    const role = this.axonRoles.get(topicBig);
    const v = role?.snapProxy?.get(payload.snap?.id);
    if (!v) return;
    const g = this._topicLifetime ? this._genCarried(role) : null;
    this._route(idBig(v.to), T.DELIVER, { topicId: idHex(topicBig), from: idHex(this.nodeId), msgs: payload.msgs || [], ...(g ? { gen: g } : {}), snap: payload.snap });
    if (payload.snap.busy === true || payload.snap.legacy === true) role.snapProxy.delete(payload.snap.id);
  },
  // The answer to the SUB that carried a reader's request came unnumbered: an
  // earlier kernel is above. The reader is told once, and stops asking.
  _snapProxyUnnumbered(topicBig, nonce) {
    const role = this.axonRoles.get(topicBig);
    if (!role?.snapProxy || !nonce) return;
    for (const [id, v] of role.snapProxy) {
      if (v.nonce !== nonce) continue;
      role.snapProxy.delete(id);
      const g = this._topicLifetime ? this._genCarried(role) : null;
      this._route(idBig(v.to), T.DELIVER, { topicId: idHex(topicBig), from: idHex(this.nodeId), msgs: [], ...(g ? { gen: g } : {}), snap: { id, legacy: true } });
    }
  },

  // ── r18: a RELAY ROLE revalidates its own attachment (Aster 3481ccc3, Orion 36b7670e) ──
  // A relay carries its OWN attachment's generation down to its readers. A
  // relay that reads nothing has no catch-up of its own to re-attach it, and a
  // renewal with nothing new is not answered, so it went on naming the old
  // root for ever. The rule:
  //   1. Data from the attached parent naming another root is a PROMPT, not a
  //      fact. It changes no attachment. At most one per topic per
  //      CATCHUP_HINT_MIN_MS.
  //   2. The relay asks its parent, with a nonce, to answer even when nothing
  //      is new. A bounded number of times.
  //   3. Only the nonce-bearing answer moves the attachment. When it names a
  //      root other than the one held before, the relay sends each of its
  //      subscribers ONE empty frame naming the confirmed generation.
  //      That frame is a BEST-EFFORT PUSH (Aster 19ef1423): sent once, not
  //      repeated, not acknowledged, and NEVER taken as received.
  //   4. What covers its loss is RECOVERY ON RENEWAL (r22, Aster 253ce050):
  //      every SUB reports the root its sender last confirmed (`genSeen`),
  //      and a parent whose generation names another root answers that
  //      renewal with the current generation and the nonce. So a reader that
  //      missed the push is told at its next renewal, quiet topic or not; a
  //      lost answer is covered by the renewal after it. A reader that is
  //      current gets no reply.
  _revalidateOnData(role, topicBig, gen, fromHex) {
    if (!role || role.isRoot || !gen || !gen.root) return;
    if (this._catchUp.has(topicBig) || this._revalidate.has(topicBig)) return;      // a catch-up's own request is answered with a nonce too
    const a = this._attach.get(topicBig);
    if (!a || !a.gen || a.from !== fromHex || a.gen.root === gen.root) return;
    const now = this._now();
    const last = this._revalidateHintAt.get(topicBig);
    if (last !== undefined && now - last < CATCHUP_HINT_MIN_MS) { this._catchUpStats.hintsHeld++; return; }
    this._revalidateHintAt.set(topicBig, now);
    this._revalidate.set(topicBig, { state: 'waiting', dueAt: now + this._catchUpDelayDraw(), attempts: 0, askedAt: 0, ask: false });
    this._catchUpStats.revalidations++;
    this._log('info', 'relay-revalidate-start', { topic: idHex(topicBig).slice(0, 12) });
  },
  _revalidateTakeAsk(topicBig) {
    const rv = this._revalidate.get(topicBig);
    if (!rv || !rv.ask) return false;
    rv.ask = false;
    return true;
  },
  _revalidateTick(now) {
    for (const [topicBig, rv] of this._revalidate) {
      const role = this.axonRoles.get(topicBig);
      if (!role || role.isRoot) { this._revalidate.delete(topicBig); continue; }
      if (rv.state === 'waiting' && now >= rv.dueAt) {
        rv.state = 'asked'; rv.askedAt = now; rv.attempts++; rv.ask = true;
        this._sendSubscribe(topicBig);
        if (rv.ask) rv.ask = false;
      } else if (rv.state === 'asked' && now - rv.askedAt >= CATCHUP_WAIT_MS * (2 ** (rv.attempts - 1))) {
        if (rv.attempts >= CATCHUP_MAX_ATTEMPTS) {
          this._revalidate.delete(topicBig);
          this._log('warn', 'relay-revalidate-failed', { topic: idHex(topicBig).slice(0, 12), attempts: rv.attempts });
        } else { rv.state = 'waiting'; rv.dueAt = now + this._catchUpDelayDraw(); }
      }
    }
  },
  // Called at an ACCEPTED, nonce-bearing deliver, after the attachment moved.
  _revalidateSettled(role, topicBig, rootWas, gen) {
    this._revalidate.delete(topicBig);
    if (!role || role.isRoot || !gen || !rootWas || rootWas === gen.root) return;
    let n = 0;
    for (const subHex of role.subscribers.keys()) {
      try { this._route(idBig(subHex), T.DELIVER, { topicId: idHex(topicBig), from: idHex(this.nodeId), msgs: [], gen: { ...gen } }); n++; } catch { /* best-effort: the next frame names it too */ }
    }
    this._log('info', 'relay-generation-passed-down', { topic: idHex(topicBig).slice(0, 12), to: n });
  },
};

export default topicStoreMethods;
