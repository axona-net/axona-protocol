// smoke_runner_failure_report.mjs — a failing suite's report names the check that failed.
//
// WHY. run.mjs printed the LAST 25 LINES of a failed suite. A suite of 90 checks prints its one
// ✗ line wherever the check sits and then 60 more ✓ lines, so the report showed 25 passes and
// the summary "89 passed, 1 failed". On 2026-12-27 and 12-28 fence_bridge_return_peer failed
// 1 of 90 in three full runs and passed alone 66 of 66; the failing check was never named
// (council: Orion 51e0ed71, Aster 7f6f235d). The report must carry every line that marks a
// failure, wherever it is, and the whole output must be kept on disk.
import { failureReport, keepOutput, captureOutput } from './lib/failureReport.mjs';
import { readFileSync, rmSync, existsSync } from 'node:fs';
import { PassThrough } from 'node:stream';

// To SEE the runner's report: AXONA_RUNNER_DEMO_FAIL=1 node test/run.mjs
// This suite then fails on purpose, with its failing line far above the tail.
if (process.env.AXONA_RUNNER_DEMO_FAIL) {
  console.log('  ✗ DEMO: a failing check, printed first, 40 lines above the summary');
  for (let i = 0; i < 40; i++) console.log(`  ✓ demo padding ${i}`);
  console.log('\nResult: 40 passed, 1 failed');
  process.exit(1);
}

let passed = 0, failed = 0;
const check = (l, c, x = '') => { if (c) { console.log(`  ✓ ${l}`); passed++; } else { console.log(`  ✗ ${l} ${x}`); failed++; } };

// 90 checks, the 7th fails, the summary is the last line.
const lines = [];
for (let i = 1; i <= 90; i++) lines.push(i === 7 ? '  ✗ 7 the backup keeps its record got {"kept":false}' : `  ✓ ${i} a check that passes`);
lines.push('', 'fence_x: 89 passed, 1 failed');
const out = lines.join('\n');

const r = failureReport(out);
check('the failing check is in the report though it is 85 lines from the end',
  r.marked.some((m) => m.text.includes('✗ 7 the backup keeps its record')), JSON.stringify(r.marked));
check('it carries its line number in the suite\'s output', r.marked.some((m) => m.line === 7), JSON.stringify(r.marked));
check('the tail is still there, with the summary', r.tail.at(-1) === 'fence_x: 89 passed, 1 failed' && r.tail.length === 25);
check('a failing line already inside the tail is not printed twice',
  failureReport('a\n  ✗ late one\nsummary').marked.length === 0 && failureReport('a\n  ✗ late one\nsummary').tail.includes('  ✗ late one'));

// What counts as a mark: the house ✗, TAP's "not ok", an uncaught error's first line, an assertion.
const kinds = ['  ✗ a', 'not ok 3 - b', 'AssertionError [ERR_ASSERTION]: c', 'TypeError: d is not a function', 'Error: e', '    at f (file.js:1:1)', '  ✓ ok', 'ok 4 - g', 'FAIL — 1/2 passed'];
const k = failureReport(kinds.concat(Array(30).fill('  ✓ pad')).join('\n'));
const texts = k.marked.map((m) => m.text.trim());
check('✗, not ok, AssertionError, TypeError, Error and a FAIL summary are marks',
  ['✗ a', 'not ok 3 - b', 'AssertionError [ERR_ASSERTION]: c', 'TypeError: d is not a function', 'Error: e', 'FAIL — 1/2 passed'].every((t) => texts.includes(t)), JSON.stringify(texts));
check('a passing line, TAP ok and a stack frame are not', !texts.some((t) => t === '✓ ok' || t === 'ok 4 - g' || t.startsWith('at f')), JSON.stringify(texts));

// A suite that fails 5,000 checks must not print 5,000 lines: capped, and the cap is said.
const many = failureReport(Array.from({ length: 5000 }, (_, i) => `  ✗ ${i}`).concat(Array(30).fill('  ✓ pad')).join('\n'), { maxMarked: 40 });
check('marks are capped at maxMarked and the remainder is counted', many.marked.length === 40 && many.omitted === 4960, `${many.marked.length} ${many.omitted}`);

// A suite that died with no output at all still reports, and says so.
const none = failureReport('');
check('an empty output yields no marks and one empty tail line', none.marked.length === 0 && none.tail.length === 1 && none.tail[0] === '');

// The whole output is kept on disk, byte for byte, under a name that carries the suite.
const p = keepOutput('integration/fence_x.mjs', out, { dir: null, stamp: 'T' });
check('the whole output is written to a file', existsSync(p) && readFileSync(p, 'utf8') === out, p);
check('the file name carries the suite and no path separator from it', /fence_x\.mjs/.test(p) && !/integration\/fence_x/.test(p), p);
rmSync(p, { force: true });

// r2 (Orion 485aaacf, Aster ec9f1df4). Marks the first pattern missed, each above the tail.
const pad = Array(30).fill('  ✓ pad');
const marksOf = (ls) => failureReport(ls.concat(pad).join('\n')).marked.map((m) => m.text);
const missed = ['✖ subtest name (1.2ms)', '  ❌ MESH COLLAPSED — the probe lost its channels', '[FAIL] a', 'FAILED: b', 'Result: FAIL', '2 FAILED of 9',
  '  ✘ c', '# fail 2', 'ℹ fail 1'];
for (const l of missed) check(`a mark: ${JSON.stringify(l)}`, marksOf([l]).includes(l), JSON.stringify(marksOf([l])));
// DECISION: "N passed, M failed" with M > 0 IS a mark. A suite that prints a summary per section
// has them far above the tail, and the count says how many ✗ lines to look for. M = 0 is not.
for (const l of ['fence_x: 89 passed, 1 failed', 'Result: 10 passed, 10 failed', 'section B — 3 passed, 2 failed', '3 failures', '10 FAILED'])
  check(`a mark (a count of failures above zero): ${JSON.stringify(l)}`, marksOf([l]).includes(l), JSON.stringify(marksOf([l])));
const notMarks = ['  ✓ ok', 'ok 4 - g', '    at f (file.js:1:1)', '0 failed', '89 passed, 0 failed', 'Result: 10 passed, 0 failed',
  '100 passed, 0 failed', '0 FAILED', '# fail 0', 'ℹ fail 0', '# pass 12', '  ✓ a bad frame is refused with FAIL', '  ✅ MESH SURVIVED', 'PASS — 9/9',
  '  ✓ the failed dial is retried', 'failover completed', '  ✓ 3 failed dials are counted'];
for (const l of notMarks) check(`not a mark: ${JSON.stringify(l)}`, marksOf([l]).length === 0, JSON.stringify(marksOf([l])));

// r2 (Aster ec9f1df4). run.mjs appended raw Buffers to a string. A chunk boundary inside a
// multi-byte character (✗ is three bytes) decoded each half to U+FFFD: the mark was gone from
// the captured text, from the report, and from the kept file. captureOutput() decodes per
// stream, so an incomplete character waits for its remaining bytes.
const tick = () => new Promise((r) => setImmediate(r));
const original = '  ✗ demo\n' + Array.from({ length: 30 }, (_, i) => `  ✓ pass ${i}\n`).join('');
const bytes = Buffer.from(original, 'utf8');
const at = bytes.indexOf(Buffer.from('✗', 'utf8'));
for (const cut of [at + 1, at + 2]) {
  const child = { stdout: new PassThrough(), stderr: new PassThrough() };
  const cap = captureOutput(child);
  child.stdout.write(bytes.subarray(0, cut)); await tick();
  child.stdout.write(bytes.subarray(cut)); await tick();
  child.stdout.end(); child.stderr.end(); await tick();
  const where = `✗ split after byte ${cut - at} of 3`;
  check(`${where}: the captured text is the original`, cap.text === original, JSON.stringify(cap.text.slice(0, 12)));
  const rep = failureReport(cap.text);
  check(`${where}: the report names the ✗ line as line 1`, rep.marked.length === 1 && rep.marked[0].line === 1 && rep.marked[0].text === '  ✗ demo', JSON.stringify(rep.marked));
  const kept = keepOutput('capture/split.mjs', cap.text, { stamp: `T${cut}` });
  check(`${where}: the kept file's bytes decode to the original`, Buffer.compare(readFileSync(kept), bytes) === 0, kept);
  rmSync(kept, { force: true });
}

// The same character split on stderr, and on both streams at once: each stream holds its own
// incomplete character. One shared decoder would join stdout's first byte to stderr's.
{
  const child = { stdout: new PassThrough(), stderr: new PassThrough() };
  const cap = captureOutput(child);
  const o = Buffer.from('  ✗ out\n', 'utf8'), e = Buffer.from('  ✗ err\n', 'utf8');
  child.stdout.write(o.subarray(0, 3)); await tick();   // 2 spaces + first byte of ✗
  child.stderr.write(e.subarray(0, 4)); await tick();   // 2 spaces + two bytes of ✗
  child.stdout.write(o.subarray(3)); await tick();
  child.stderr.write(e.subarray(4)); await tick();
  child.stdout.write('  ✓ out again\n'); await tick();
  child.stderr.write('  ✓ err again\n'); await tick();
  child.stdout.end(); child.stderr.end(); await tick();
  // Arrival order is kept, so chunks that end mid-line interleave mid-line. What must hold:
  // every character written is there once, and neither ✗ was broken.
  const sorted = (t) => [...t].sort().join('');
  const all = '  ✗ out\n  ✗ err\n  ✓ out again\n  ✓ err again\n';
  check('interleaved stdout and stderr chunks are all kept, each ✗ whole',
    sorted(cap.text) === sorted(all) && !cap.text.includes('\uFFFD') && cap.text.split('✗').length === 3
      && ['✗ out\n', '✗ err\n', '  ✓ out again\n', '  ✓ err again\n'].every((t) => cap.text.includes(t)), JSON.stringify(cap.text));
}

console.log(`\nResult: ${passed} passed, ${failed} failed`);
process.exit(failed === 0 ? 0 : 1);
