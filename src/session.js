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
//   seated, timedOut, unavailable }. Never satisfied by an older generation;
//   silence is never readiness. On partial-timeout only `seated` topics may
//   flush an outbox.
// =====================================================================

export const SESSION_DEFAULTS = Object.freeze({
  leaveHardDeadlineMs: 1500,
  flapWindowMs: 30_000,
  backoffMinMs: 2_000,
  backoffMaxMs: 30_000,
  seatPollMs: 100,
});

/**
 * @param {object} o
 * @param {(ctx:{gen:number}) => Promise<object>} o.connect   builds and starts a NEW peer under a NEW transport identity
 * @param {(e:object) => void}           o.onStopSubscriptions REQUIRED, synchronous
 * @param {(e:object) => Promise<void>}  o.onStartSubscriptions REQUIRED
 * @param {(e:object) => void}           [o.onDisconnected]
 * @param {(peer:object, topic:any) => Promise<boolean>|boolean} [o.seatedCheck] evidence that `topic` is attached in this peer
 * @param {object} [o.monitor]  an EnvironmentMonitor; its onLoss/onReady are wired here
 */
export function createManagedSession({
  connect, onStopSubscriptions, onStartSubscriptions, onDisconnected = () => {},
  seatedCheck = defaultSeatedCheck, monitor = null,
  now = () => Date.now(), sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
  ...opts
} = {}) {
  if (typeof connect !== 'function') throw new TypeError('createManagedSession: connect is required');
  if (typeof onStopSubscriptions !== 'function' || typeof onStartSubscriptions !== 'function') throw new TypeError('createManagedSession: onStopSubscriptions and onStartSubscriptions are required');
  const cfg = { ...SESSION_DEFAULTS, ...opts };
  const s = {
    gen: 0, state: 'idle', peer: null, nodeId: null, closed: false, suspendedBy: null,
    controller: null, registered: new Map(), lastStartAt: null, backoffMs: 0, reconnect: null, reconnects: 0,
    history: [],
  };

  const isCurrentGen = (g) => g === s.gen && s.state !== 'idle' && s.state !== 'closed';

  async function endGeneration(reason, { urgent, hardDeadlineMs }) {
    const peer = s.peer, gen = s.gen;
    if (!peer) return;
    s.state = 'stopping';
    // Fence the generation BEFORE any await: the app stops, the signal aborts.
    try { s.controller?.abort(); } catch { /* */ }
    try { onStopSubscriptions({ sessionGen: gen, reason, urgent }); } catch { /* the app's handler never blocks teardown */ }
    s.peer = null;
    let report;
    try {
      report = urgent ? await peer.closeUrgent() : await peer.leave({ drain: true, notify: true, hardDeadlineMs: hardDeadlineMs ?? cfg.leaveHardDeadlineMs });
    } catch (e) { report = { handoff: 'error', error: String(e?.message || e) }; }
    if (!urgent) { const t = peer._transport ?? peer._node?.transport; try { await t?.stop?.(); } catch { /* */ } }
    s.state = s.closed ? 'closed' : 'disconnected';
    s.history.push({ gen, reason, urgent: !!urgent, report });
    try { onDisconnected({ sessionGen: gen, reason, urgent: !!urgent, report }); } catch { /* */ }
  }

  async function startGeneration(reason) {
    // Flap control on RE-ENTRY: if the last generation lived under the window,
    // wait, doubling from backoffMinMs to backoffMaxMs.
    if (s.lastStartAt !== null && now() - s.lastStartAt < cfg.flapWindowMs) {
      s.backoffMs = s.backoffMs ? Math.min(cfg.backoffMaxMs, s.backoffMs * 2) : cfg.backoffMinMs;
      await sleep(s.backoffMs);
    } else s.backoffMs = 0;
    if (s.closed || s.suspendedBy || (monitor && !monitor.serving)) return null;
    const gen = ++s.gen;
    s.state = 'connecting';
    s.controller = new AbortController();
    const signal = s.controller.signal;
    let peer;
    try { peer = await connect({ gen }); } catch (e) { s.state = 'disconnected'; throw e; }
    if (gen !== s.gen || signal.aborted || s.closed) { try { await peer.closeUrgent?.(); } catch { /* */ } return null; }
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
    if (s.reconnect) return s.reconnect;                       // ONE coalesced owner
    s.reconnects++;
    s.reconnect = (async () => { try { return await startGeneration(reason); } finally { s.reconnect = null; } })();
    return s.reconnect;
  }

  if (monitor) {
    monitor._onLoss = (e) => { if (s.peer) endGeneration(e.reason, { urgent: e.urgent, hardDeadlineMs: e.hardDeadlineMs }); };
    monitor._onReady = (e) => { if (!s.peer && !s.closed && !s.suspendedBy) scheduleReconnect(e.reason); };
  }

  return {
    get gen() { return s.gen; },
    get state() { return s.state; },
    get peer() { return s.peer; },
    get reconnects() { return s.reconnects; },
    get history() { return s.history.slice(); },
    isCurrentGen,
    start() { return scheduleReconnect('start'); },
    async suspend(reason = 'manual', { urgent = false, hardDeadlineMs } = {}) {
      s.suspendedBy = reason;
      if (s.peer) await endGeneration(reason, { urgent, hardDeadlineMs });
    },
    resume() { s.suspendedBy = null; return scheduleReconnect('resume'); },
    async close() { s.closed = true; s.suspendedBy = 'closed'; if (s.peer) await endGeneration('closed', { urgent: false }); s.state = 'closed'; },
    whenRegistered(gen) { return s.registered.get(gen) ?? Promise.resolve(gen < s.gen ? 'aborted' : 'unknown'); },
    async whenSeated(gen, { topics = [], timeoutMs = 5000 } = {}) {
      const deadline = now() + timeoutMs;
      const seated = new Set();
      while (true) {
        if (gen !== s.gen || !s.peer || s.controller?.signal.aborted) return { status: 'aborted', seated: [...seated], timedOut: topics.filter((t) => !seated.has(t)), unavailable: [] };
        for (const t of topics) if (!seated.has(t) && await seatedCheck(s.peer, t)) seated.add(t);
        if (gen !== s.gen) return { status: 'aborted', seated: [...seated], timedOut: topics.filter((t) => !seated.has(t)), unavailable: [] };   // the generation ended during the checks
        if (seated.size === topics.length) return { status: 'seated', seated: [...seated], timedOut: [], unavailable: [] };
        if (now() >= deadline) return { status: 'partial-timeout', seated: [...seated], timedOut: topics.filter((t) => !seated.has(t)), unavailable: [] };
        await sleep(cfg.seatPollMs);
      }
    },
  };
}

/** Evidence that a topic is attached in this peer: an upstream, an attachment or a role for it. */
export async function defaultSeatedCheck(peer, topic) {
  const am = peer?._requireAxonaManager?.('session') ?? peer?._axonaManager;
  if (!am) return false;
  let tb;
  try { tb = (await peer._resolveReadTopic(topic, 'session')).topicIdBig; } catch { return false; }
  if (!am.mySubscriptions?.has(tb)) return false;
  return !!(am._upstream?.get(tb)?.length || am._attach?.get(tb) || am.axonRoles?.get(tb));
}
