// =====================================================================
// @axona/protocol/std/desktop.js — is this a desktop browser?
//
// Part of `std`. The one place an Axona application reads a user-agent
// string, so that every application reads it the same way.
//
// WHY IT EXISTS. David, 2026-12-22: a hidden tab leaves the mesh at once
// everywhere, with a 30 second grace on a desktop only. A phone suspends a
// hidden page in about three seconds (iOS) and cuts its background network
// inside a minute (Android): a node that waits there is stopped mid-wait and
// never leaves. A desktop browser keeps a hidden tab running, and a person
// flipping between tabs should not leave the mesh and rejoin it on every flip.
//
// WHY IT IS NOT IN THE KERNEL. The kernel measures capability from behaviour
// and reads no user-agent string. This is a policy judgement about a class of
// device. The APPLICATION makes it and passes the result to attachBrowser:
//
//   import { attachBrowser, hiddenGraceMs } from '@axona/protocol/std';
//   attachBrowser(monitor, window, document, { hiddenGraceMs: hiddenGraceMs(window) });
//
// Unknown counts as NOT desktop: the cost of a wrong "desktop" is a node that
// never leaves; the cost of a wrong "not desktop" is one extra reconnect.
// =====================================================================

/** How long a hidden DESKTOP tab may stay in the mesh before it leaves. */
export const DESKTOP_HIDDEN_GRACE_MS = 30_000;

/**
 * True only for a browser that positively identifies as a desktop one. An
 * iPad that sends a Mac user-agent and an Android tablet are not.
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

/** The grace to pass to attachBrowser: 30 s on a desktop browser, 0 anywhere else. */
export const hiddenGraceMs = (win = globalThis.window) => (isDesktopBrowser(win) ? DESKTOP_HIDDEN_GRACE_MS : 0);
