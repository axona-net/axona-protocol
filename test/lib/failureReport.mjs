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

// A mark: the house ✗; TAP's "not ok"; the first line of an uncaught error
// ("TypeError: …", "AssertionError [ERR_ASSERTION]: …", "Error: …"); a FAIL
// summary. Stack frames ("    at …") and passing lines are not marks.
const MARK = /✗|^\s*not ok\b|^\s*(?:Uncaught\s+)?[A-Za-z]*(?:Error|Exception)\b[^\n]*:|^\s*FAIL\b/;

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
    if (!MARK.test(lines[i])) continue;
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
