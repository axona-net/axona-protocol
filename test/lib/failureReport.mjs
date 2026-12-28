// failureReport.mjs — what run.mjs prints, and keeps, for a suite that failed.
//
// Through 4.176.1 the runner printed the last 25 lines of a failed suite. A suite
// prints its ✗ line where the check sits, then every later ✓, then a summary; the
// tail of a 90-check suite is 25 passes and "89 passed, 1 failed". The failing
// check's name was lost each time (fence_bridge_return_peer, 2026-12-27 and 12-28).
//
// failureReport() returns every line that MARKS a failure and lies above the tail,
// with its line number, then the tail. keepOutput() writes the whole output to a
// file, so the report can point at it.
import { mkdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

// A mark is a line that says something failed. One alternative per form:
//   [✗✘✖❌]            the house ✗, node --test's ✖, graduation_probe's ❌
//   not ok             TAP
//   …Error: / …Exception:   the first line of an uncaught error or an assertion
//   FAIL, FAILED, FAILURE(S) in capitals, anywhere: "[FAIL]", "FAILED:",
//                      "Result: FAIL", "2 FAILED of 9" — but not "0 FAILED"
//   N failed / N failures / N failing, N above zero, any case
//   "# fail N" / "ℹ fail N", N above zero: node --test's summary
// DECISION on "89 passed, 1 failed": a summary with a count ABOVE ZERO is a mark.
// A suite that prints one summary per section has them far above the tail, and
// the count says how many ✗ lines to look for. "0 failed" is never a mark.
// Stack frames ("    at …") are not marks. A line that OPENS with a pass sign
// (✓ ✔ ✅, TAP "ok", PASS) is never a mark, whatever its label says: a suite of
// "✓ a bad frame is refused with FAIL" lines would fill the cap and push the
// real ✗ out of the report.
const MARK = new RegExp([
  /[✗✘✖❌]/,
  /^\s*not ok\b/,
  /^\s*(?:Uncaught\s+)?[A-Za-z]*(?:Error|Exception)\b[^\n]*:/,
  /(?<!\b0\s+)\bFAIL(?:ED|URES?)?\b/,
  /\b[1-9]\d*\s+(?:[Ff]ailed|[Ff]ailures?|[Ff]ailing)\b/,
  /^\s*[#ℹ]\s*fail\s+[1-9]/,
].map((r) => r.source).join('|'));
const PASS_LED = /^\s*(?:[✓✔✅]|ok\b|PASS\b)/;

/** @param {string} line */
export function isMark(line) {
  return !PASS_LED.test(line) && MARK.test(line);
}

/**
 * @param {string} output  a suite's whole stdout+stderr
 * @param {{ tail?: number, maxMarked?: number }} [opts]
 * @returns {{ marked: { line: number, text: string }[], omitted: number, tail: string[] }}
 *   `marked` holds marks ABOVE the tail (a mark inside the tail is already shown);
 *   `omitted` counts marks dropped by the cap.
 */
export function failureReport(output, { tail = 25, maxMarked = 40 } = {}) {
  const lines = String(output ?? '').trimEnd().split('\n');
  const tailStart = Math.max(0, lines.length - tail);
  const marked = [];
  let omitted = 0;
  for (let i = 0; i < tailStart; i++) {
    if (!isMark(lines[i])) continue;
    if (marked.length < maxMarked) marked.push({ line: i + 1, text: lines[i] });
    else omitted++;
  }
  return { marked, omitted, tail: lines.slice(tailStart) };
}

/**
 * Write a suite's whole output to a file and return the path.
 * @param {string} file    the suite's manifest name, e.g. "integration/fence_x.mjs"
 * @param {string} output
 * @param {{ dir?: string|null, stamp?: string }} [opts]  dir defaults to
 *   $AXONA_TEST_LOG_DIR, else <tmpdir>/axona-test-failures
 */
export function keepOutput(file, output, { dir = null, stamp = null } = {}) {
  const d = dir ?? process.env.AXONA_TEST_LOG_DIR ?? join(tmpdir(), 'axona-test-failures');
  mkdirSync(d, { recursive: true });
  const s = stamp ?? new Date().toISOString().replace(/[:.]/g, '-');
  const p = join(d, `${s}-${String(file).replace(/[\\/]/g, '__')}.log`);
  writeFileSync(p, String(output ?? ''));
  return p;
}

/**
 * Attach to a child's stdout and stderr and accumulate what they write, in
 * arrival order, as one string.
 * @param {{ stdout: import('node:stream').Readable, stderr: import('node:stream').Readable }} child
 * @returns {{ readonly text: string }}
 *
 * setEncoding gives EACH stream its own decoder, which holds an incomplete
 * multi-byte character until its remaining bytes arrive. Appending raw Buffers
 * (`out += d`) decoded each chunk alone: a ✗ cut by a chunk boundary became
 * U+FFFD twice and the failure mark was gone (Aster ec9f1df4).
 */
export function captureOutput(child) {
  let out = '';
  child.stdout.setEncoding('utf8');
  child.stderr.setEncoding('utf8');
  child.stdout.on('data', (d) => { out += d; });
  child.stderr.on('data', (d) => { out += d; });
  return { get text() { return out; } };
}
