// =====================================================================
// EnvironmentMonitor — Environment-Gated Disconnect v0.2 (axona-docs
// fd0f9f0; Orion c2748669, 58f9e6f4, 8c5c486f; Aster aceddf45, 75bc4b84,
// 233d2c56). CLIENT ONLY: browser/PWA apps and interactive Node seats. It is
// never attached to a relay process.
//
// One state machine for every runtime. Signals are INJECTED (signal(kind) and
// tick()), so the whole monitor runs in Node tests; the adapters at the bottom
// only translate DOM or OS events into those calls.
//
// Each signal is classified:
//   urgent      the runtime can no longer serve, and its sockets may already
//               be dead: close locally, now (closeUrgent).
//   orderly     the runtime is about to stop serving and can still talk:
//               leave with one hard deadline.
//   diagnostic  logged and reported, never acted on (thresholds unmeasured).
//   restore     a blocking condition has cleared.
// Serving is possible only when no blocking condition stands and, after a
// suspend, `stabilizeTicks` consecutive ticks have each arrived within
// `stableTickMaxMs` of the last.
// =====================================================================

export const MONITOR_DEFAULTS = Object.freeze({
  sleepDriftMs: 2500,        // wall clock ahead of the monotonic clock by more than this across one tick: a suspend
  stabilizeTicks: 2,         // good ticks needed after a suspend before serving again
  stableTickMaxMs: 350,      // a good tick arrives within this of the previous one (ticks every 250 ms while stabilizing)
  lagDiagMs: 350,            // a tick this late, with both clocks agreeing: a scheduling stall, diagnostic only
  // Runtime stress (David 2026-12-22): a node that cannot keep time, or whose
  // heap is nearly full, leaves in an orderly way and returns when it can.
  stressLeave: null,         // null: the adapter decides (browser on, Node seat off); true/false: explicit
  stressLagMs: 1000,         // a tick more than this late counts toward stress
  stressSustainMs: 10_000,   // stress stands once late ticks (or a full heap) have run this long without a good tick
  stressRecoverMs: 10_000,   // and clears after this long of good ticks
  memStressRatio: 0.9,       // heap used / heap limit at or above this is stress (Chromium only: no other browser reports it)
});

/** kind → { action, blocks?, clears?, hardDeadlineMs? } */
export const SIGNALS = Object.freeze({
  'visibility-hidden':   { action: 'orderly', blocks: 'hidden', hardDeadlineMs: 1500 },
  'pagehide':            { action: 'orderly', blocks: 'hidden', hardDeadlineMs: 1000 },
  'page-freeze':         { action: 'urgent',  blocks: 'frozen' },
  'network-offline':     { action: 'urgent',  blocks: 'offline' },
  'interfaces-none':     { action: 'urgent',  blocks: 'offline' },
  'os-suspend-sleep':    { action: 'urgent',  blocks: 'suspended' },
  'runtime-stress':      { action: 'orderly', blocks: 'stressed', hardDeadlineMs: 1500 },
  'runtime-stress-cleared': { action: 'restore', clears: 'stressed' },
  'origin-lock-yield':   { action: 'orderly', blocks: 'follower', hardDeadlineMs: 1500 },
  'origin-lock-lost':    { action: 'urgent',  blocks: 'follower' },
  'visibility-visible':  { action: 'restore', clears: 'hidden' },
  'pageshow':            { action: 'restore', clears: 'hidden' },
  'page-resume':         { action: 'restore', clears: 'frozen' },
  'network-online':      { action: 'restore', clears: 'offline' },
  'interfaces-live':     { action: 'restore', clears: 'offline' },
  'origin-lock-held':    { action: 'restore', clears: 'follower' },
  'event-loop-lag':      { action: 'diagnostic' },
  'clock-step':          { action: 'diagnostic' },
  'connection-hint':     { action: 'diagnostic' },
});

export class EnvironmentMonitor {
  /**
   * @param {object} o
   * @param {(e:{reason:string, urgent:boolean, hardDeadlineMs?:number}) => void} [o.onLoss]
   * @param {(e:{reason:string}) => void} [o.onReady]      serving became possible again
   * @param {(e:{kind:string, detail?:object}) => void} [o.onDiagnostic]
   * @param {() => number} [o.now]   wall clock (ms)
   * @param {() => number} [o.mono]  monotonic clock (ms)
   */
  constructor({ onLoss = () => {}, onReady = () => {}, onDiagnostic = () => {}, now = () => Date.now(), mono = () => performance.now(), ...opts } = {}) {
    this.cfg = { ...MONITOR_DEFAULTS, ...opts };
    this._onLoss = onLoss; this._onReady = onReady; this._onDiagnostic = onDiagnostic;
    this._now = now; this._mono = mono;
    this.blocking = new Set();
    this._goodTicks = 0;
    this._last = null;                    // { wall, mono } at the previous tick
    this._badRunMs = 0;                   // how long late ticks or a full heap have run
    this._okRunMs = 0;                    // how long good ticks have run since stress stood
    this._memRatio = null;                // last heap used / limit the adapter reported
    this.diagnostics = [];
  }

  get serving() { return this.blocking.size === 0; }

  /** Feed one named signal. Returns the action taken. */
  signal(kind, detail = undefined) {
    const def = SIGNALS[kind];
    if (!def) return 'unknown';
    if (def.action === 'diagnostic') { this._diag(kind, detail); return 'diagnostic'; }
    if (def.action === 'restore') {
      const was = this.serving;
      this.blocking.delete(def.clears);
      if (!was && this.serving) this._onReady({ reason: kind });
      return 'restore';
    }
    const was = this.serving;
    this.blocking.add(def.blocks);
    if (def.blocks === 'suspended') this._goodTicks = 0;
    if (was) this._onLoss({ reason: kind, urgent: def.action === 'urgent', ...(def.hardDeadlineMs ? { hardDeadlineMs: def.hardDeadlineMs } : {}) });
    return def.action;
  }

  /**
   * One clock sample. Call it on a timer (every second while serving, every
   * 250 ms while stabilizing). Classifies what happened since the last tick:
   *   wall jumped ahead of mono by > sleepDriftMs   → os-suspend-sleep (urgent)
   *   wall jumped BACK                              → clock-step (diagnostic)
   *   both clocks late by > lagDiagMs, agreeing     → event-loop-lag (diagnostic)
   *   late by > stressLagMs, or the heap full, for stressSustainMs → runtime-stress (orderly)
   * After a suspend, `stabilizeTicks` consecutive ticks within
   * `stableTickMaxMs` clear it.
   *
   * `expectedMs` is the delay this tick was armed with (the adapters pass it).
   * Lateness is measured against it.
   */
  tick(expectedMs = 1000) {
    const wall = this._now(), mono = this._mono();
    const last = this._last; this._last = { wall, mono };
    if (!last) return 'first';
    const dWall = wall - last.wall, dMono = mono - last.mono;
    if (dWall - dMono > this.cfg.sleepDriftMs) { this._badRunMs = 0; this._okRunMs = 0; this.signal('os-suspend-sleep', { dWall, dMono }); return 'suspend'; }
    if (dWall < 0) { this._diag('clock-step', { dWall, dMono }); return 'clock-step'; }
    if (this.blocking.has('suspended')) {
      if (dMono <= this.cfg.stableTickMaxMs) this._goodTicks++; else this._goodTicks = 0;
      if (this._goodTicks >= this.cfg.stabilizeTicks) {
        const was = this.serving;
        this.blocking.delete('suspended'); this._goodTicks = 0;
        if (!was && this.serving) this._onReady({ reason: 'stabilized' });
        return 'stabilized';
      }
      return 'stabilizing';
    }
    const lateMs = dMono - (Number.isFinite(expectedMs) && expectedMs >= 0 ? expectedMs : 1000);
    const stress = this._stress(lateMs, dMono);
    if (stress) return stress;
    if (lateMs > this.cfg.lagDiagMs) { this._diag('event-loop-lag', { dWall, dMono, lateMs }); return 'lag'; }
    return 'ok';
  }

  /** The adapter reports heap used / heap limit, or null where the browser does not say. */
  noteMemory(ratio) { this._memRatio = Number.isFinite(ratio) && ratio >= 0 ? ratio : null; }

  /**
   * Runtime stress. A hidden or frozen page is not judged on lateness: the
   * browser slows its timers on purpose, and that is not this node failing. A
   * late tick there is ignored outright; an on-time one still counts toward
   * recovery. Returns 'stress' / 'stress-cleared' when the state changed.
   */
  _stress(lateMs, dMono) {
    if (this.cfg.stressLeave !== true) return null;
    const late = lateMs > this.cfg.stressLagMs;
    const unjudged = this.blocking.has('hidden') || this.blocking.has('frozen');
    const memFull = this._memRatio !== null && this._memRatio >= this.cfg.memStressRatio;
    if ((late && !unjudged) || memFull) {
      this._okRunMs = 0; this._badRunMs += dMono;
      if (!this.blocking.has('stressed') && this._badRunMs >= this.cfg.stressSustainMs) {
        this.signal('runtime-stress', { lateMs, ...(memFull ? { memRatio: this._memRatio } : {}), ranMs: this._badRunMs });
        return 'stress';
      }
      return null;
    }
    if (late) return null;                                           // late while hidden: says nothing either way
    this._badRunMs = 0;
    if (this.blocking.has('stressed')) {
      this._okRunMs += dMono;
      if (this._okRunMs >= this.cfg.stressRecoverMs) { this._okRunMs = 0; this.signal('runtime-stress-cleared'); return 'stress-cleared'; }
    }
    return null;
  }

  _diag(kind, detail) {
    const e = { kind, ...(detail ? { detail } : {}) };
    this.diagnostics.push(e);
    if (this.diagnostics.length > 64) this.diagnostics.shift();
    try { this._onDiagnostic(e); } catch { /* a diagnostic sink never throws into the monitor */ }
  }
}

// ── adapters ─────────────────────────────────────────────────────────────
// Thin translators. Each returns a detach function.

/**
 * The tick clock both adapters share. It RE-ARMS after every tick and picks its
 * delay then: `fastMs` while a suspend is stabilizing, `baseMs` otherwise. A
 * fixed 1000 ms interval could never produce two ticks within stableTickMaxMs
 * (350), so a suspend was never cleared (Aster fe176420, Orion eb617ade).
 */
export function tickLoop(monitor, { baseMs = 1000, fastMs = 250, each = null, unref = false } = {}) {
  let timer = null, stopped = false;
  const arm = () => {
    if (stopped) return;
    const delay = monitor.blocking.has('suspended') ? fastMs : baseMs;
    timer = setTimeout(() => {
      try { if (each) each(); } catch { /* */ }
      try { monitor.tick(delay); } catch { /* a tick never throws into the timer */ }
      arm();
    }, delay);
    if (unref && typeof timer?.unref === 'function') timer.unref();
  };
  arm();
  return () => { stopped = true; if (timer) clearTimeout(timer); timer = null; };
}

/** How long a hidden DESKTOP tab may stay in the mesh before it leaves (David 2026-12-22). */
export const DESKTOP_HIDDEN_GRACE_MS = 30_000;

/**
 * True only for a browser that positively identifies as a desktop one. A phone
 * or tablet gets NO grace: iOS suspends a hidden page in about three seconds
 * and Android cuts background network inside a minute, so a node that waits
 * there is stopped mid-wait and never leaves. Unknown counts as not desktop.
 */
export function isDesktopBrowser(win = globalThis.window) {
  const nav = win?.navigator;
  if (!nav) return false;
  const ua = String(nav.userAgent || '');
  if (/Mobi|Android|iPhone|iPad|iPod/i.test(ua)) return false;
  const uad = nav.userAgentData;
  if (uad && (uad.mobile === true || /Android|iOS/i.test(String(uad.platform || '')))) return false;
  if (/Macintosh/.test(ua) && Number(nav.maxTouchPoints) > 1) return false;   // iPadOS sends a desktop-class UA
  return /Windows NT|Macintosh|X11|Linux|CrOS/.test(ua);
}

/**
 * Browser: visibility, pagehide/pageshow, freeze/resume, online/offline.
 *
 * `hiddenGraceMs`: how long a tab that goes hidden WHILE ATTACHED waits before
 * the orderly leave. Default: DESKTOP_HIDDEN_GRACE_MS on a desktop browser, 0
 * everywhere else (leave at once). Becoming visible inside the grace cancels
 * it and nothing is signalled. pagehide, freeze and offline are never delayed,
 * and each ends a pending grace: the browser gives no second chance there. A
 * page that is ALREADY hidden at attach gets no grace: how long it has been
 * hidden is unknown.
 *
 * It also turns runtime-stress leaving ON (unless the monitor was built with
 * stressLeave: false) and feeds the monitor the heap ratio before each tick.
 */
export function attachBrowser(monitor, win = globalThis.window, doc = globalThis.document, { baseMs = 1000, fastMs = 250, hiddenGraceMs = undefined, setTimer = setTimeout, clearTimer = clearTimeout } = {}) {
  if (!win || !doc) return () => {};
  const listen = (t, el, ev, fn) => { el.addEventListener(ev, fn); t.push(() => el.removeEventListener(ev, fn)); };
  const off = [];
  const grace = Number.isFinite(hiddenGraceMs) && hiddenGraceMs >= 0 ? hiddenGraceMs : (isDesktopBrowser(win) ? DESKTOP_HIDDEN_GRACE_MS : 0);
  let graceTimer = null;
  const endGrace = () => { if (graceTimer !== null) { clearTimer(graceTimer); graceTimer = null; } };
  // The state the page is ALREADY in: no event is coming for it.
  if (doc.visibilityState === 'hidden') monitor.signal('visibility-hidden');
  if (win.navigator && win.navigator.onLine === false) monitor.signal('network-offline');
  listen(off, doc, 'visibilitychange', () => {
    if (doc.visibilityState !== 'hidden') { endGrace(); monitor.signal('visibility-visible'); return; }
    if (grace <= 0) { monitor.signal('visibility-hidden'); return; }
    if (graceTimer !== null) return;                                   // one grace per hidden spell
    graceTimer = setTimer(() => {
      graceTimer = null;
      if (doc.visibilityState === 'hidden') monitor.signal('visibility-hidden', { graceMs: grace });
    }, grace);
  });
  listen(off, win, 'pagehide', () => { endGrace(); monitor.signal('pagehide'); });
  listen(off, win, 'pageshow', () => monitor.signal('pageshow'));
  listen(off, doc, 'freeze', () => { endGrace(); monitor.signal('page-freeze'); });
  listen(off, doc, 'resume', () => monitor.signal('page-resume'));
  listen(off, win, 'offline', () => { endGrace(); monitor.signal('network-offline'); });
  listen(off, win, 'online', () => monitor.signal('network-online'));
  off.push(endGrace);
  if (monitor.cfg.stressLeave === null) monitor.cfg.stressLeave = true;          // a browser node leaves under stress
  // Heap use, where the browser reports it (Chromium's performance.memory). Read before each tick.
  const heap = () => { const pm = win.performance?.memory; monitor.noteMemory(pm && pm.jsHeapSizeLimit > 0 ? pm.usedJSHeapSize / pm.jsHeapSizeLimit : null); };
  off.push(tickLoop(monitor, { baseMs, fastMs, each: heap }));
  return () => { for (const f of off) try { f(); } catch { /* */ } };
}

/** Node: clock ticks and the presence of a non-loopback interface. */
export function attachNode(monitor, { os, intervalMs = 1000, fastMs = 250 } = {}) {
  const live = () => {
    if (!os?.networkInterfaces) return true;
    return Object.values(os.networkInterfaces()).flat().some((i) => i && !i.internal);
  };
  if (monitor.cfg.stressLeave === null) monitor.cfg.stressLeave = false;         // a Node seat does not leave on lag unless asked to
  let wasLive = live();
  if (!wasLive) monitor.signal('interfaces-none');                     // already offline at attach
  return tickLoop(monitor, { baseMs: intervalMs, fastMs, unref: true, each: () => {
    const now = live();
    if (now !== wasLive) { monitor.signal(now ? 'interfaces-live' : 'interfaces-none'); wasLive = now; }
  } });
}
