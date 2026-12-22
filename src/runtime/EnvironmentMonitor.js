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
});

/** kind → { action, blocks?, clears?, hardDeadlineMs? } */
export const SIGNALS = Object.freeze({
  'visibility-hidden':   { action: 'orderly', blocks: 'hidden', hardDeadlineMs: 1500 },
  'pagehide':            { action: 'orderly', blocks: 'hidden', hardDeadlineMs: 1000 },
  'page-freeze':         { action: 'urgent',  blocks: 'frozen' },
  'network-offline':     { action: 'urgent',  blocks: 'offline' },
  'interfaces-none':     { action: 'urgent',  blocks: 'offline' },
  'os-suspend-sleep':    { action: 'urgent',  blocks: 'suspended' },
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
   * After a suspend, `stabilizeTicks` consecutive ticks within
   * `stableTickMaxMs` clear it.
   */
  tick() {
    const wall = this._now(), mono = this._mono();
    const last = this._last; this._last = { wall, mono };
    if (!last) return 'first';
    const dWall = wall - last.wall, dMono = mono - last.mono;
    if (dWall - dMono > this.cfg.sleepDriftMs) { this.signal('os-suspend-sleep', { dWall, dMono }); return 'suspend'; }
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
    if (dMono > this.cfg.lagDiagMs + 1000) { this._diag('event-loop-lag', { dWall, dMono }); return 'lag'; }
    return 'ok';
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
    timer = setTimeout(() => {
      try { monitor.tick(); if (each) each(); } catch { /* a tick never throws into the timer */ }
      arm();
    }, monitor.blocking.has('suspended') ? fastMs : baseMs);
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
  off.push(tickLoop(monitor, { baseMs, fastMs }));
  return () => { for (const f of off) try { f(); } catch { /* */ } };
}

/** Node: clock ticks and the presence of a non-loopback interface. */
export function attachNode(monitor, { os, intervalMs = 1000, fastMs = 250 } = {}) {
  const live = () => {
    if (!os?.networkInterfaces) return true;
    return Object.values(os.networkInterfaces()).flat().some((i) => i && !i.internal);
  };
  let wasLive = live();
  if (!wasLive) monitor.signal('interfaces-none');                     // already offline at attach
  return tickLoop(monitor, { baseMs: intervalMs, fastMs, unref: true, each: () => {
    const now = live();
    if (now !== wasLive) { monitor.signal(now ? 'interfaces-live' : 'interfaces-none'); wasLive = now; }
  } });
}
