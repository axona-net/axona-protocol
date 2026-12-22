// =====================================================================
// createManagedSession — Environment-Gated Disconnect v0.2 (axona-docs
// fd0f9f0; Orion c2748669, 58f9e6f4, 8c5c486f; Aster aceddf45, 75bc4b84,
// 233d2c56). CLIENT ONLY.
//
// A session runs GENERATIONS. Each generation is one peer under one fresh
// transport identity. The application owns its subscriptions: the session
// tells it when to stop and when to start them, and never keeps or replays
// them behind its back.
//
//   loss of serving capability → the current generation ends AT ONCE:
//     onStopSubscriptions (synchronous, the generation's signal aborts), then
//     closeUrgent() or leave({ hardDeadlineMs }), then onDisconnected, which
//     fires only after the peer and transport have stopped.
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
 * @param {(err:Error, e:{reason:string}) => void} [o.onConnectError]  a reconnect the SESSION started (the monitor said ready) whose connect() threw. start() and resume() reject to their caller instead.
 * @param {(peer:object, topic:any) => Promise<boolean>|boolean} [o.seatedCheck] evidence that `topic` is attached in this peer
 * @param {object} [o.monitor]  an EnvironmentMonitor; its onLoss/onReady are wired here
 */
export function createManagedSession({
  connect, onStopSubscriptions, onStartSubscriptions, onDisconnected = () => {}, onConnectError = () => {},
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
      } catch (e) { report = { handoff: 'error', error: String(e?.message || e) }; }
      if (!urgent) { const t = peer._transport ?? peer._node?.transport; try { await t?.stop?.(); } catch { /* */ } }
      setState(gen, s.closed ? 'closed' : 'disconnected');
      s.history.push({ gen, reason, urgent: !!urgent, report });
      try { onDisconnected({ sessionGen: gen, reason, urgent: !!urgent, report }); } catch { /* */ }
    })();
    const tracked = td.finally(() => { if (s.teardown === tracked) s.teardown = null; });
    s.teardown = tracked;
    return tracked;
  }

  async function startGeneration(reason) {
    // The old generation is off the wire and has reported before the new one connects.
    while (s.teardown) await s.teardown;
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
    try { outcome = await Promise.race([dial.then((p) => ({ peer: p })), gaveUp]); }
    catch (e) { clearTimeout(ct); signal.removeEventListener('abort', onAbort); setState(gen, s.closed ? 'closed' : 'disconnected'); if (signal.aborted) { s.cancelledConnects++; return null; } throw e; }
    clearTimeout(ct); signal.removeEventListener('abort', onAbort);
    if (typeof outcome === 'string') {
      s.cancelledConnects++;
      try { controller.abort(); } catch { /* */ }
      dial.then((late) => late?.closeUrgent?.(), () => {}).catch(() => {});   // the late peer is closed when it arrives, never adopted
      setState(gen, s.closed ? 'closed' : 'disconnected');
      if (outcome === 'timeout') { s.history.push({ gen, reason: 'connect-timeout', urgent: true, report: { handoff: 'none', connectTimeoutMs: cfg.connectTimeoutMs } }); }
      return null;
    }
    peer = outcome.peer;
    // Eligibility is asked AGAIN: a loss, a suspend or a close while connect()
    // was pending found no peer to end. Its result is closed here, never adopted.
    if (gen !== s.gen || signal.aborted || !eligible()) {
      s.cancelledConnects++;
      try { controller.abort(); } catch { /* */ }
      try { await peer?.closeUrgent?.(); } catch { /* */ }
      setState(gen, s.closed ? 'closed' : 'disconnected');
      return null;
    }
    const nodeId = typeof peer.nodeId === 'string' ? peer.nodeId : (peer._nodeIdHex?.() ?? null);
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
    isCurrentGen,
    start() { return scheduleReconnect('start'); },
    async suspend(reason = 'manual', { urgent = false, hardDeadlineMs } = {}) {
      s.suspendedBy = reason;
      await endGeneration(reason, { urgent, hardDeadlineMs });
    },
    resume() { s.suspendedBy = null; return scheduleReconnect('resume'); },
    async close() { s.closed = true; s.suspendedBy = 'closed'; await endGeneration('closed', { urgent: false }); if (!s.peer) s.state = 'closed'; },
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
 * Evidence that a topic is SERVED in this peer, now:
 *   - this node is the topic's ROOT, and not a role staged for a merge; or
 *   - Topic Lifetime armed: the attachment names a parent and a generation and
 *     a reply to this node's own request COMMITTED it. peer.sub() writes the
 *     attachment record before it sends the SUB, so the record alone proves
 *     nothing (Orion eb617ade); or
 *   - Topic Lifetime off: an upstream is pinned.
 * A backup, read-holder or staging role with no attachment is not evidence.
 */
export async function defaultSeatedCheck(peer, topic) {
  const am = peer?._requireAxonaManager?.('session') ?? peer?._axonaManager;
  if (!am) return false;
  let tb;
  try { tb = (await peer._resolveReadTopic(topic, 'session')).topicIdBig; } catch { return false; }
  if (!am.mySubscriptions?.has(tb)) return false;
  const role = am.axonRoles?.get(tb);
  if (role?.isRoot && !role.staging) return true;
  if (am._topicLifetime) { const a = am._attach?.get(tb); return !!(a && a.from && a.gen && a.committed > 0); }
  return !!(am._upstream?.get(tb)?.length);
}
