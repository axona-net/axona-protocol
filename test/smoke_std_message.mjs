// smoke_std_message.mjs — the canonical pub/sub message convention (std/message).
// Every reference app publishes makeMessage() and renders readMessage(); this
// pins the contract so cross-app interop can't silently drift back to
// "[object Object]".
import { makeMessage, readMessage, readSender, MESSAGE_FORMAT } from '../std/message.js';

let passed = 0, failed = 0;
const check = (l, c, x = '') => { if (c) { console.log(`  ✓ ${l}`); passed++; } else { console.log(`  ✗ ${l} ${x}`); failed++; } };

console.log('std/message — canonical pub/sub message convention');

// makeMessage
const m = makeMessage('hello, world', { node: 'abcd1234' });
check('makeMessage stamps the format version', m.v === MESSAGE_FORMAT);
check('makeMessage carries text', m.text === 'hello, world');
check('makeMessage merges app extras', m.node === 'abcd1234');
check('makeMessage coerces non-string text', makeMessage(42).text === '42');
check('makeMessage handles null', makeMessage(null).text === '');

// readMessage — tolerant across every shape an app might receive
check('reads canonical { v, text }',        readMessage(makeMessage('hi')) === 'hi');
check('reads a bare string (legacy/demo)',  readMessage('plain string') === 'plain string');
check('reads a { message } object',         readMessage({ message: 'via message field' }) === 'via message field');
check('reads { text } without v',           readMessage({ text: 'body' }) === 'body');
check('arbitrary object → JSON, never [object Object]', (() => {
  const out = readMessage({ a: 1, b: 2 });
  return out !== '[object Object]' && out.includes('"a"');
})());
check('null/undefined → empty string',      readMessage(null) === '' && readMessage(undefined) === '');
check('number → string',                    readMessage(7) === '7');

// the exact bug this convention prevents: minimal's object rendered by another app
check('minimal {text,node} renders as the text (not [object Object])',
  readMessage(makeMessage('Hello from minimal', { node: 'ff00' })) === 'Hello from minimal');

// readSender
check('readSender prefers the authenticated signerPubkey',
  readSender({ signerPubkey: 'deadbeefcafe', message: makeMessage('x') }, 8) === 'deadbeef');
check('readSender falls back to a body node hint',
  readSender({ message: { text: 'x', node: 'abcd1234ef' } }, 8) === 'abcd1234');
check('readSender → (unknown) with nothing to show', readSender({}) === '(unknown)');

// 4.176.1: the std barrel carries the message module, and every '@axona/protocol/std…'
// specifier the kernel names in its source (error text and comments included) is one the
// package's exports map resolves. Before 4.176.1 the barrel omitted message.js, and the
// publish-size error told the reader to import '@axona/protocol/std/chunk', which fails.
{
  const std = await import('../std/index.js');
  check('std barrel exports makeMessage',   std.makeMessage === makeMessage);
  check('std barrel exports readMessage',   std.readMessage === readMessage);
  check('std barrel exports readSender',    std.readSender === readSender);
  check('std barrel exports MESSAGE_FORMAT', std.MESSAGE_FORMAT === MESSAGE_FORMAT);
  const { readFileSync, readdirSync, statSync } = await import('node:fs');
  const { fileURLToPath } = await import('node:url');
  const root = fileURLToPath(new URL('..', import.meta.url));
  const files = [];
  const walk = (d) => { for (const f of readdirSync(d)) { const q = d + '/' + f; if (statSync(q).isDirectory()) walk(q); else if (/\.m?js$/.test(f)) files.push(q); } };
  walk(root + 'src'); walk(root + 'std');
  const named = new Map();
  for (const f of files) for (const m of readFileSync(f, 'utf8').matchAll(/@axona\/protocol\/std(?:\/[A-Za-z0-9_.-]+)?/g)) { if (!named.has(m[0])) named.set(m[0], f.slice(root.length)); }
  const bad = [];
  for (const [spec, where] of named) { try { import.meta.resolve(spec); } catch { bad.push(`${spec} (${where})`); } }
  check('the kernel names at least one std specifier', named.size >= 2, String(named.size));
  check('every std specifier named in src/ and std/ resolves', bad.length === 0, bad.join('; '));
}

console.log(`\nResult: ${passed} passed, ${failed} failed`);
process.exit(failed === 0 ? 0 : 1);
