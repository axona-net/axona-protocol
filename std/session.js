// =====================================================================
// @axona/protocol/std/session.js — createManagedSession. Environment-Gated
// Disconnect (axona-docs architecture/Environment-Gated-Disconnect-v0.3.md;
// Orion c2748669, 58f9e6f4, 8c5c486f; Aster aceddf45, 75bc4b84, 233d2c56).
// CLIENT ONLY.
//
// Part of `std` (David 2026-12-22: "Yes, move them into the std library"):
// an app-layer helper built ONLY on the public AxonaPeer API. It calls
// peer.leave(), peer.closeUrgent(), peer.nodeId and peer.isSeated(), and
// nothing with an underscore. Relays vendor src/ only, so this file is never
// on a relay.
//
// A session runs GENERATIONS. Each generation is one peer under one fresh
// transport identity. The application owns its subscriptions: the session
// tells it when to stop and when to start them, and never keeps or replays
// them behind its back.
//
//   loss of serving capability → the current generation ends AT ONCE:
//     onStopSubscriptions (synchronous, the generation's signal aborts), then
//     closeUrgent() or leave({ hardDeadlineMs }), then onDisconnected, which
//     fires only after the peer and transport have stopped. "Stopped" is the
//     peer's own report, closed === true, and nothing less. A transport whose
//     stop threw is NOT disconnected: the session keeps the peer as a cleanup
//     handle, says so through onCloseError and the state 'close-failed', and
//     dials no replacement. The next start, resume or ready asks it to close
//     again first; onDisconnected fires then, once, and only then does the
//     next generation connect. Two transports of one session never overlap.
//   ready again → ONE coalesced reconnect: backoff if generations are cycling
//     (2 s doubling to 30 s when the last one lived under flapWindowMs), a
//     fresh peer from `connect()`, then onStartSubscriptions.
//
// whenRegistered(gen): onStartSubscriptions has settled for THAT generation
//   (local: a peer.sub() resolves after it sends the SUB).
// whenSeated(gen, { topics, timeoutMs }): current-generation attachment
//   evidence per topic; { status: 'seated' | 'partial-timeout' | 'aborted',
//   seated, timedOut, unavailable }. Never satisfied by an older generation,
//   nor by one that ended while a check was awaited; each check is bounded;
//   silence is never readiness. On partial-timeout only `seated` topics may
//   flush an outbox.
//   ATTACHMENT-SCOPED (Aster 9b9ca81a a): 'seated' proves a subscription seat.
//   It does NOT prove the app has processed replay through its checkpoint. An
//   outbox whose writes depend on continuity needs the app's own per-topic
//   replay-ready decision, which this prototype does not provide.
// =====================================================================

export const SESSION_DEFAULTS = Object.freeze({
  cancelSettleMs: 30_000,    // how long the slot waits for a CANCELLED connect to settle and close what it built
  leaveHardDeadlineMs: 1500,
  connectTimeoutMs: 30_000,     // a connector that ignores its signal cannot hold re-entry past this
  flapWindowMs: 30_000,
  backoffMinMs: 2_000,
  backoffMaxMs: 30_000,
  seatPollMs: 100,
});

/**
 * @param {object} o
 * @param {(ctx:{gen:number, signal:AbortSignal}) => Promise<object>} o.connect   builds and starts a NEW peer under a NEW transport identity; `signal` aborts if the generation is cancelled while connecting
 * @param {(e:object) => void}           o.onStopSubscriptions REQUIRED, synchronous
 * @param {(e:object) => Promise<void>}  o.onStartSubscriptions REQUIRED
 * @param {(e:object) => void}           [o.onDisconnected]
 * @param {(e:{sessionGen:number, reason:string, urgent:boolean, report:object, attempts:number}) => void} [o.onCloseError]  a generation's transport did not confirm its stop. onDisconnected has NOT fired for it and no replacement will be dialled until a later attempt closes it.
 * @param {(err:Error, e:{reason:string}) => void} [o.onConnectError]  a reconnect the SESSION started (the monitor said ready) whose connect() threw. start() and resume() reject to their caller instead.
 * @param {(peer:object, topic:any) => Promise<boolean>|boolean} [o.seatedCheck] evidence that `topic` is attached in this peer
 * @param {object} [o.monitor]  an EnvironmentMonitor; its onLoss/onReady are wired here
 */
export function createManagedSession({
  connect, onStopSubscriptions, onStartSubscriptions, onDisconnected = () => {}, onConnectError = () => {}, onCloseError = () => {},
  seatedCheck = defaultSeatedCheck, monitor = null,
  now = () => Date.now(), sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
  ...opts
} = {}) {
  if (typeof connect !== 'function') throw new TypeError('createManagedSession: connect is required');
  if (typeof onStopSubscriptions !== 'function' || typeof onStartSubscriptions !== 'function') throw new TypeError('createManagedSession: onStopSubscriptions and onStartSubscriptions are required');
  const cfg = { ...SESSION_DEFAULTS, ...opts };
  const s = {
    gen: 0, state: 'idle', peer: null, nodeId: null, closed: false, suspendedBy: null,
    controller: null, registered: new Map(), lastStartAt: null, backoffMs: 0, reconnect: null, again: false, reconnects: 0,
    cancelledConnects: 0, teardown: null,
    unclosed: null,            // { close, gen, reason, urgent, attempts, adopted }: a generation whose transport did not confirm its stop; close() asks again
    history: [],
  };

  const isCurrentGen = (g) => g === s.gen && s.state !== 'idle' && s.state !== 'closed';
  // May a generation serve right now? Asked before a connect and again after it.
  const eligible = () => !s.closed && !s.suspendedBy && (!monitor || monitor.serving);
  // A state write belongs to a generation; a finished one never writes over its successor.
  const setState = (gen, st) => { if (gen === s.gen) s.state = st; };

  // End the current generation. Returns the TEARDOWN promise, which the next
  // generation waits on, so onDisconnected(g) always precedes connect(g + 1).
  // With no peer yet (a connect in flight) it cancels that connect instead:
  // its signal aborts, and its late result is closed and never adopted.
  function endGeneration(reason, { urgent, hardDeadlineMs } = {}) {
    const peer = s.peer, gen = s.gen;
    if (!peer) {
      if (s.state === 'connecting' && s.controller && !s.controller.signal.aborted) { try { s.controller.abort(); } catch { /* */ } }
      return s.teardown ?? Promise.resolve();
    }
    s.state = 'stopping';
    // Fence the generation BEFORE any await: the app stops, the signal aborts.
    try { s.controller?.abort(); } catch { /* */ }
    try { onStopSubscriptions({ sessionGen: gen, reason, urgent }); } catch { /* the app's handler never blocks teardown */ }
    s.peer = null;
    const td = (async () => {
      let report;
      try {
        report = urgent ? await peer.closeUrgent() : await peer.leave({ drain: true, notify: true, hardDeadlineMs: hardDeadlineMs ?? cfg.leaveHardDeadlineMs });
      } catch (e) { report = { handoff: 'error', error: String(e?.message || e), closed: false }; }
      // An orderly leave whose transport did not stop gets ONE urgent close, at
      // once: the wire work is over either way and nothing is left to send.
      if (!urgent && report?.closed !== true) {
        const again = await closeAgain(peer);
        const { closeError: firstError, ...rest } = report ?? {};
        report = again.closed === true
          ? { ...rest, closed: true, closedBy: 'urgent-retry', ...(firstError ? { firstCloseError: firstError } : {}) }
          : { ...rest, closed: false, closeError: again.closeError ?? firstError ?? 'closure not confirmed' };
      }
      if (report?.closed === true) { disconnected(gen, reason, urgent, report); return; }
      // CLOSURE NOT CONFIRMED (r5; Aster 2dfa509a). The transport of this
      // generation may still be registered and listening. It is NOT reported
      // disconnected, and nothing is dialled beside it: the peer is kept as the
      // cleanup handle, and the next start tries the close again first.
      s.unclosed = { close: () => closeAgain(peer), gen, reason, urgent: !!urgent, attempts: 1, adopted: true };
      setState(gen, 'close-failed');
      s.history.push({ gen, reason: 'close-failed', urgent: !!urgent, report, during: reason });
      try { onCloseError({ sessionGen: gen, reason, urgent: !!urgent, report, attempts: 1 }); } catch { /* the app's handler never throws into the session */ }
    })();
    const tracked = td.finally(() => { if (s.teardown === tracked) s.teardown = null; });
    s.teardown = tracked;
    return tracked;
  }

  // The generation is over and its transport has CONFIRMED its stop.
  function disconnected(gen, reason, urgent, report) {
    setState(gen, s.closed ? 'closed' : 'disconnected');
    s.history.push({ gen, reason, urgent: !!urgent, report });
    try { onDisconnected({ sessionGen: gen, reason, urgent: !!urgent, report }); } catch { /* */ }
  }
  const closeAgain = async (peer) => {
    try { return (await peer.closeUrgent()) ?? { closed: false }; }
    catch (e) { return { handoff: 'error', closed: false, closeError: String(e?.message || e) }; }
  };
  // The retained handle of a generation whose transport did not stop: asked to
  // close again. True when nothing is left unclosed. onDisconnected for that
  // generation fires here, once, when the close is confirmed.
  async function settleUnclosed() {
    const u = s.unclosed;
    if (!u) return true;
    let report;
    try { report = (await u.close()) ?? { closed: false }; }
    catch (e) { report = { handoff: 'error', closed: false, closeError: String(e?.message || e) }; }
    if (s.unclosed !== u) return !s.unclosed;                          // another caller settled it meanwhile
    if (report.closed === true) {
      s.unclosed = null;
      // A generation that was adopted reports disconnected now. One that was
      // cancelled BEFORE adoption never started subscriptions and never fired
      // onStopSubscriptions, so it has nothing to report: its slot is free.
      if (u.adopted) disconnected(u.gen, u.reason, u.urgent, { ...report, closeAttempts: u.attempts + 1 });
      else { setState(u.gen, s.closed ? 'closed' : 'disconnected'); s.history.push({ gen: u.gen, reason: 'cancelled-connect-closed', urgent: true, report: { ...report, closeAttempts: u.attempts + 1 } }); }
      return true;
    }
    u.attempts++;
    s.history.push({ gen: u.gen, reason: 'close-failed', urgent: u.urgent, report, during: u.reason });
    try { onCloseError({ sessionGen: u.gen, reason: u.reason, urgent: u.urgent, report, attempts: u.attempts }); } catch { /* */ }
    return false;
  }

  // A CONNECT THAT WAS NOT ADOPTED STILL OWNS WHAT IT BUILT (r6; Aster 6405114c).
  // Cancelled, timed out, or returned to a session that may no longer serve:
  // the generation ends AT ONCE for its caller, and the slot is held apart from
  // that, until whatever the dial built has confirmed its close. `outcome` is
  // the dial's settlement, or a promise of it. The teardown promise this
  // installs is what the next generation waits on.
  //   - it returned a peer: closeUrgent(), and the report is read;
  //   - it rejected saying `closed: false` with a `cleanup` (connect() does):
  //     the cleanup is kept as the retry handle;
  //   - it rejected with nothing built, or already closed: the slot is free;
  //   - it has NOT settled within cancelSettleMs: its closure is UNKNOWN. That
  //     is surfaced (close-failed, `unsettled`) and the slot is HELD: the dial
  //     stays this generation's to account for, and nothing is dialled beside a
  //     transport nobody can vouch for. A deadline cannot prove it is gone
  //     (Aster 647542e2, superseding the r3 re-entry rule for this case). When
  //     the dial does settle, its close is read like any other; a late close
  //     that fails keeps its retry handle.
  // A connector that REJECTS has returned control. That proves the promise
  // settled. It does NOT prove what the connector left allocated (r8; Aster
  // 4de0b849). The slot is released on POSITIVE word only:
  //   - `closed: true`, or `allocated: false`: nothing is left;
  //   - a `cleanup` function: it is kept as the retry handle;
  //   - anything else (a bare error, `closed: false` with no handle, a thrown
  //     string): closure is UNKNOWN. It is surfaced (close-failed, `unknown`)
  //     and the slot is HELD. There is nothing to retry, so only close() ends
  //     it, and close() reports close-failed.
  // connect() says which on every error it throws. A foreign connector that
  // guarantees a clean rejection says so itself: it sets `closed: true`.
  function ownUnadopted(gen, why, settlement) {
    const closeOutcome = async (o) => {
      if (o && o.peer) return { report: await closeAgain(o.peer), close: () => closeAgain(o.peer) };
      const err = o?.err;
      const says = (k) => { try { return err !== null && (typeof err === 'object' || typeof err === 'function') ? err[k] : undefined; } catch { return undefined; } };
      if (says('closed') === true || says('allocated') === false) return { report: { closed: true }, close: null };
      const cleanup = says('cleanup');
      if (typeof cleanup === 'function') {
        const closeError = says('closeError');
        return { report: { closed: false, closeError: closeError ?? 'the transport did not confirm its stop' }, close: async () => (await cleanup()) ?? { closed: false } };
      }
      const unknown = { closed: false, unknown: true, closeError: 'the connector rejected without saying what it left allocated' };
      return { report: unknown, close: async () => unknown };
    };
    const retain = (close, report) => {
      s.unclosed = { close, gen, reason: why, urgent: true, attempts: 1, adopted: false };
      setState(gen, 'close-failed');
      s.history.push({ gen, reason: 'close-failed', urgent: true, report, during: why });
      try { onCloseError({ sessionGen: gen, reason: why, urgent: true, report, attempts: 1 }); } catch { /* */ }
    };
    const td = (async () => {
      let timer = null;
      const unsettled = new Promise((res) => { timer = setTimeout(() => res(null), Math.max(0, cfg.cancelSettleMs)); });
      const o = await Promise.race([Promise.resolve(settlement), unsettled]);
      clearTimeout(timer);
      if (o === null) {
        // UNKNOWN CLOSURE. The handle below is asked at every later start,
        // resume, ready and close. Until the dial settles it can only answer
        // "not settled". Once it has, the first ask reads the close that was
        // begun on arrival, and later asks retry a close that failed.
        const unsettledReport = { closed: false, closeError: `the cancelled connect has not settled (waited ${cfg.cancelSettleMs} ms)`, unsettled: true };
        let arrived = null, retry = null;
        Promise.resolve(settlement).then((late) => { arrived = closeOutcome(late); arrived.catch(() => {}); });
        const close = async () => {
          if (retry) return retry();
          if (!arrived) return unsettledReport;
          const { report, close: again } = await arrived;
          if (report.closed === true) return { closed: true };
          retry = again;
          return report;
        };
        retain(close, unsettledReport);
        return;
      }
      const { report, close } = await closeOutcome(o);
      if (report.closed === true) { setState(gen, s.closed ? 'closed' : 'disconnected'); return; }
      retain(close, report);
    })();
    const tracked = td.finally(() => { if (s.teardown === tracked) s.teardown = null; });
    s.teardown = tracked;
    return tracked;
  }

  async function startGeneration(reason) {
    // The old generation is off the wire and has reported before the new one connects.
    while (s.teardown) await s.teardown;
    // And its transport has STOPPED. One that has not is tried again here; while
    // it will not stop, no replacement is dialled.
    if (!(await settleUnclosed())) return null;
    // Flap control on RE-ENTRY: if the last generation lived under the window,
    // wait, doubling from backoffMinMs to backoffMaxMs.
    if (s.lastStartAt !== null && now() - s.lastStartAt < cfg.flapWindowMs) {
      s.backoffMs = s.backoffMs ? Math.min(cfg.backoffMaxMs, s.backoffMs * 2) : cfg.backoffMinMs;
      await sleep(s.backoffMs);
    } else s.backoffMs = 0;
    if (!eligible()) return null;
    // r3 (Aster 9b9ca81a): start() and resume() are IDEMPOTENT. With a live
    // generation there is nothing to start: r2 minted a second peer beside the
    // first, with no stop and no leave for it.
    if (s.peer) return s.gen;
    const gen = ++s.gen;
    s.state = 'connecting';
    const controller = s.controller = new AbortController();
    const signal = controller.signal;
    let peer;
    // r3 (Aster 9b9ca81a b): the connect is BOUNDED and does not hold re-entry.
    // It races its own cancellation and connectTimeoutMs. A connector that
    // ignores the signal loses the race; whatever it returns later is closed.
    const dial = Promise.resolve().then(() => connect({ gen, signal }));
    let ct = null, onAbort = null;
    const gaveUp = new Promise((res) => {
      ct = setTimeout(() => res('timeout'), cfg.connectTimeoutMs);
      onAbort = () => res('cancelled');
      signal.addEventListener('abort', onAbort, { once: true });
    });
    let outcome;
    const settlement = dial.then((p) => ({ peer: p }), (err) => ({ err }));   // never rejects: the dial's end, whichever it was
    try { outcome = await Promise.race([dial.then((p) => ({ peer: p })), gaveUp]); }
    catch (e) {
      clearTimeout(ct); signal.removeEventListener('abort', onAbort);
      // The connect threw. What it built is its to close, and it says whether it did.
      const cancelled = signal.aborted;
      await ownUnadopted(gen, cancelled ? 'connect-cancelled' : 'connect-failed', { err: e });
      if (cancelled) { s.cancelledConnects++; return null; }
      throw e;
    }
    clearTimeout(ct); signal.removeEventListener('abort', onAbort);
    if (typeof outcome === 'string') {
      s.cancelledConnects++;
      try { controller.abort(); } catch { /* */ }
      if (outcome === 'timeout') { s.history.push({ gen, reason: 'connect-timeout', urgent: true, report: { handoff: 'none', connectTimeoutMs: cfg.connectTimeoutMs } }); }
      // The generation is over for its caller NOW. The slot is not: it waits,
      // through s.teardown, for the dial to settle and close what it built.
      s.state = 'stopping';
      ownUnadopted(gen, outcome === 'timeout' ? 'connect-timeout' : 'connect-cancelled', settlement);
      return null;
    }
    peer = outcome.peer;
    // Eligibility is asked AGAIN: a loss, a suspend or a close while connect()
    // was pending found no peer to end. Its result is closed here, never adopted.
    if (gen !== s.gen || signal.aborted || !eligible()) {
      s.cancelledConnects++;
      try { controller.abort(); } catch { /* */ }
      await ownUnadopted(gen, 'connect-not-adopted', { peer });
      return null;
    }
    const nodeId = typeof peer.nodeId === 'string' ? peer.nodeId : null;
    const nodeIdChanged = s.nodeId === null ? true : nodeId !== s.nodeId;   // the old id is compared, never reported
    s.nodeId = nodeId; s.peer = peer; s.lastStartAt = now();
    s.state = 'starting-subscriptions';
    const done = (async () => {
      await onStartSubscriptions({ peer, nodeId, nodeIdChanged, sessionGen: gen, signal, reason });
      if (gen === s.gen && !signal.aborted) s.state = 'active';
    })();
    s.registered.set(gen, done.then(() => (gen === s.gen && !signal.aborted ? 'registered' : 'aborted'), () => 'aborted'));
    return gen;
  }

  function scheduleReconnect(reason) {
    // ONE coalesced owner. A request that arrives while it runs is remembered:
    // if the running attempt was cancelled, the owner tries once more.
    if (s.reconnect) { s.again = true; return s.reconnect; }
    if (s.peer && !s.teardown) return Promise.resolve(s.gen);   // r3: already serving; nothing to schedule
    s.reconnects++;
    s.reconnect = (async () => {
      try {
        for (;;) {
          s.again = false;
          const g = await startGeneration(reason);
          if (g !== null || !s.again || !eligible()) return g;
        }
      } finally { s.reconnect = null; }
    })();
    return s.reconnect;
  }

  if (monitor) {
    monitor._onLoss = (e) => { endGeneration(e.reason, { urgent: e.urgent, hardDeadlineMs: e.hardDeadlineMs }); };
    // Nobody awaits a reconnect the monitor starts. A connect() that throws
    // there (no mesh formed, the bridge refused) must not become an unhandled
    // rejection, which ends a Node seat: it is recorded and handed to the app.
    // The session does not retry by itself; the app, or the next ready, does.
    monitor._onReady = (e) => {
      if (s.peer || !eligible()) return;
      scheduleReconnect(e.reason).catch((err) => {
        s.history.push({ gen: s.gen, reason: 'connect-failed', urgent: true, report: { handoff: 'none', error: String(err?.message || err), during: e.reason } });
        try { onConnectError(err, { reason: e.reason }); } catch { /* the app's handler never throws into the session */ }
      });
    };
  }

  // A check that cannot outlive its deadline or its generation.
  const bounded = (make, ms, signal) => {
    let t, onAbort;
    const late = new Promise((r) => { t = setTimeout(() => r({ late: true }), Math.max(0, ms)); onAbort = () => r({ late: true }); signal?.addEventListener?.('abort', onAbort, { once: true }); });
    const run = Promise.resolve().then(make).then((v) => ({ v: !!v }), () => ({ v: false }));
    return Promise.race([run, late]).finally(() => { clearTimeout(t); signal?.removeEventListener?.('abort', onAbort); });
  };

  return {
    get gen() { return s.gen; },
    get state() { return s.state; },
    get peer() { return s.peer; },
    get reconnects() { return s.reconnects; },
    get cancelledConnects() { return s.cancelledConnects; },
    get history() { return s.history.slice(); },
    /** A generation whose transport has not confirmed its stop, or null. */
    get unclosed() { return s.unclosed ? { gen: s.unclosed.gen, reason: s.unclosed.reason, attempts: s.unclosed.attempts } : null; },
    isCurrentGen,
    start() { return scheduleReconnect('start'); },
    async suspend(reason = 'manual', { urgent = false, hardDeadlineMs } = {}) {
      s.suspendedBy = reason;
      await endGeneration(reason, { urgent, hardDeadlineMs });
    },
    resume() { s.suspendedBy = null; return scheduleReconnect('resume'); },
    async close() {
      s.closed = true; s.suspendedBy = 'closed';
      await endGeneration('closed', { urgent: false });
      while (s.teardown) await s.teardown;
      const settled = await settleUnclosed();                          // a last attempt on a retained handle
      if (!s.peer) s.state = settled ? 'closed' : 'close-failed';
    },
    whenRegistered(gen) { return s.registered.get(gen) ?? Promise.resolve(gen < s.gen ? 'aborted' : 'unknown'); },
    async whenSeated(gen, { topics = [], timeoutMs = 5000 } = {}) {
      const deadline = now() + timeoutMs;
      const seated = new Set();
      // The peer and the signal of THIS generation, captured once. A suspend
      // aborts the signal and clears the peer without changing the number, so
      // the number alone does not say the generation is alive.
      const peer = gen === s.gen ? s.peer : null;
      const signal = gen === s.gen ? s.controller?.signal : null;
      const alive = () => gen === s.gen && !!peer && s.peer === peer && !!signal && !signal.aborted;
      const aborted = () => ({ status: 'aborted', seated: [], timedOut: [...topics], unavailable: [] });   // an ended generation releases nothing
      while (true) {
        if (!alive()) return aborted();
        for (const t of topics) {
          if (seated.has(t)) continue;
          const left = deadline - now();
          if (left <= 0) break;
          const r = await bounded(() => seatedCheck(peer, t, { signal, sessionGen: gen }), left, signal);
          if (!alive()) return aborted();                              // revalidated after EVERY await
          if (r.v === true) seated.add(t);
        }
        if (seated.size === topics.length) return { status: 'seated', seated: [...seated], timedOut: [], unavailable: [] };
        if (now() >= deadline) return { status: 'partial-timeout', seated: [...seated], timedOut: topics.filter((t) => !seated.has(t)), unavailable: [] };
        await sleep(Math.max(1, Math.min(cfg.seatPollMs, deadline - now())));
      }
    },
  };
}

/**
 * Evidence that a topic is SERVED in this peer, now: the peer's own public
 * answer, peer.isSeated(topic). A peer that cannot answer is not seated.
 */
export async function defaultSeatedCheck(peer, topic) {
  if (typeof peer?.isSeated !== 'function') return false;
  try { return !!(await peer.isSeated(topic)); } catch { return false; }
}
