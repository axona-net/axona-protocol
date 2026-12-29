// =====================================================================
// refresh.js — the signed "refresh request": the AUTHOR asks that one
//              publication of a message be held again (Republish v0.7).
//
// A second copy of a held message is a duplicate. `peer.pub` signs a new
// envelope on every call, so a retry is a later-signed copy by construction
// and no holder can tell it from a request to keep the message longer. The
// request is what tells them apart: a small object signed by the SAME key
// that signed the envelope, naming the exact publication it speaks for.
//
//   signedBytes = utf8( canonical({
//     d: REFRESH_DOMAIN, topicId, msgId, pubTs, pubSeq, opId, ts }) )
//   signature   = 'ed25519:' + hex( ed25519.sign(privkey, signedBytes) )
//
// `pubTs` + `pubSeq` are the `ts` and `seq` the envelope signed: the exact
// publication (Aster dc9b26bf, Orion ee96d887). `opId` names the operation:
// a pending re-send reuses the pair and so the opId, and a confirmation
// names the one refresh it speaks for. `ts` is when the author asked.
//
// This module decides nothing about a role. It builds, shapes, verifies and
// orders requests. Whether a holder TAKES one is decided where the held
// entry is (wireHandlers.js, _refreshBind and the callers of refreshLater).
// Modelled on kill.js; the domain tag keeps a refresh signature from ever
// being replayed as an envelope or a kill signature (E-4).
// =====================================================================

import { canonical }                        from './post.js';
import { sign, verify, importPublicKey }    from './ed25519.js';

/** Domain-separation tag folded into the signed core (E-4). */
export const REFRESH_DOMAIN = 'axona:pubsub-refresh:v1';
/** The `kind` a request carries on the wire. */
export const REFRESH_KIND   = 'axona/refresh/1';

const _enc = new TextEncoder();
const HEX  = /^[0-9a-f]+$/;
const isHex = (s, n) => typeof s === 'string' && s.length === n && HEX.test(s);
const isTime = (n) => Number.isSafeInteger(n) && n >= 0;

function bytesToHex(bytes) {
  let hex = '';
  for (let i = 0; i < bytes.length; i++) hex += bytes[i].toString(16).padStart(2, '0');
  return hex;
}
function hexToBytes(hex) {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < hex.length; i += 2) out[i / 2] = parseInt(hex.substr(i, 2), 16);
  return out;
}

/** A fresh operation id: 32 hex. Made once per pub(..., { refresh: true }). */
export function newOpId() {
  const b = new Uint8Array(16); globalThis.crypto.getRandomValues(b);
  return bytesToHex(b);
}

const FIELDS = ['kind', 'topicId', 'msgId', 'pubTs', 'pubSeq', 'opId', 'ts', 'signerPubkey', 'signature'];

/**
 * The request as a holder may keep it: the nine fields at their fixed lengths
 * and NOTHING ELSE, or null. A tenth field, a field at another length or an
 * upper-case hex digit makes it no request at all. What a holder stores and
 * sends on is this copy, never the object a frame brought, so the bytes a
 * request can cost are bounded here.
 */
export function shapeRefresh(req) {
  if (!req || typeof req !== 'object' || Array.isArray(req)) return null;
  const keys = Object.keys(req);
  if (keys.length !== FIELDS.length) return null;
  for (const k of keys) if (!FIELDS.includes(k)) return null;
  if (req.kind !== REFRESH_KIND) return null;
  if (!isHex(req.topicId, 66) || !isHex(req.msgId, 64) || !isHex(req.opId, 32) || !isHex(req.signerPubkey, 64)) return null;
  if (!isTime(req.pubTs) || !isTime(req.pubSeq) || !isTime(req.ts)) return null;
  if (typeof req.signature !== 'string' || !req.signature.startsWith('ed25519:') || !isHex(req.signature.slice(8), 128)) return null;
  return {
    kind: REFRESH_KIND, topicId: req.topicId, msgId: req.msgId, pubTs: req.pubTs, pubSeq: req.pubSeq,
    opId: req.opId, ts: req.ts, signerPubkey: req.signerPubkey, signature: req.signature,
  };
}

/**
 * Build (and sign) a refresh request for one publication.
 *
 * @param {object} opts
 * @param {string} opts.topicId   66-char hex topic id
 * @param {string} opts.msgId     64-char hex message id
 * @param {number} opts.pubTs     the `ts` the envelope signed
 * @param {number} opts.pubSeq    the `seq` the envelope signed
 * @param {string} [opts.opId]    32 hex; a fresh one when omitted
 * @param {number} [opts.ts]      when the author asked; defaults to Date.now()
 * @param {object} opts.identity  { privateKey (CryptoKey), pubkeyHex }
 * @returns {Promise<object>} signed request
 */
export async function buildRefresh({ topicId, msgId, pubTs, pubSeq, opId = newOpId(), ts = Date.now(), identity }) {
  if (!identity || !identity.privateKey || typeof identity.pubkeyHex !== 'string') {
    throw new TypeError('buildRefresh: identity with privateKey + pubkeyHex required');
  }
  const core = { d: REFRESH_DOMAIN, topicId, msgId, pubTs, pubSeq, opId, ts };
  const sigBytes = await sign(identity.privateKey, _enc.encode(canonical(core)));
  const req = shapeRefresh({
    kind: REFRESH_KIND, topicId, msgId, pubTs, pubSeq, opId, ts,
    signerPubkey: identity.pubkeyHex, signature: 'ed25519:' + bytesToHex(sigBytes),
  });
  if (!req) throw new TypeError('buildRefresh: a field is missing or at the wrong length');
  return req;
}

/**
 * Verify a request's shape and signature. Returns `{ ok, reason?, req? }`
 * where `req` is the shaped copy. Does NOT decide whether a holder takes it:
 * the caller binds it to a verified envelope, to the role's topic and to the
 * entry it holds.
 */
export async function verifyRefresh(request) {
  const req = shapeRefresh(request);
  if (!req) return { ok: false, reason: 'bad_shape' };
  const bytes = _enc.encode(canonical({
    d: REFRESH_DOMAIN, topicId: req.topicId, msgId: req.msgId, pubTs: req.pubTs, pubSeq: req.pubSeq, opId: req.opId, ts: req.ts,
  }));
  let ok = false;
  try {
    const pubKey = await importPublicKey(hexToBytes(req.signerPubkey));
    ok = await verify(pubKey, bytes, hexToBytes(req.signature.slice(8)));
  } catch { ok = false; }
  if (!ok) return { ok: false, reason: 'bad_signature' };
  return { ok: true, req };
}

/**
 * Is request `b` LATER than request `a`? Ordered by `ts`, and two at one `ts`
 * by `opId` as a string, so every holder that sees both ends on the same one
 * (one author, two devices, one millisecond). No `a`: any request is later.
 */
export function refreshLater(a, b) {
  if (!b) return false;
  if (!a) return true;
  if (b.ts !== a.ts) return b.ts > a.ts;
  return b.opId > a.opId;
}

/**
 * The `msgs[]` entry a holder sends for a cached entry. ONE builder for every
 * path (fan-out, replay, replicate, sync, merge export, handoff), so none can
 * leave the request or the hold bound behind. An entry with neither is the
 * four fields it always was.
 */
export function wireEntryOf(c) {
  const e = { json: c.json, publishTs: c.publishTs, msgId: c.msgId, seq: c.seq };
  if (c.req) e.req = c.req;
  if (Number.isFinite(c.holdTs)) e.holdTs = c.holdTs;
  return e;
}

/** What a kept request costs an entry, in bytes (cache and wire accounting). */
export function refreshBytes(req) {
  return req ? JSON.stringify(req).length + 8 : 0;
}
