#!/usr/bin/env node
// =====================================================================
// fence_replica_beside_handover.mjs — a REPLICA that lands beside a round
// (Aster 3d7897e0, 2026-12-24)
//
// Two roots can exchange bodies outside a hand-over: a REPLICATE that
// arrives at a node holding the root claim is unioned in and the node
// keeps its claim (the UNION_AT_ROOT policy, syncEngine.js). The round's
// admission counts what the old root exports against what the new root
// already holds. This fence fixes what happens when ONE body of the export
// reaches the new root as a replica at each of two moments:
//
//   BEFORE the header   the body is already held when the round is
//                       admitted: it is counted as SHARED, not as new.
//   AFTER the header,   the round was admitted counting it as new; the
//   before its frame    replica lands first; the frame that carries it
//                       then adds nothing for that id.
//
// In both: the logged shared count is as stated, the new root ends with
// exactly the exported ids (each once), and a seated subscriber is sent
// each body ONCE.
//
// Run: node test/fence_replica_beside_handover.mjs
// =====================================================================
import { splitScene, idHex } from './lib/mergeFixture.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const CUT = { cutover: true };
const SUB = 'cc' + '00'.repeat(32);   // a subscriber seated at the new root

async function mk(name) {
  const S = await splitScene(name, { wOpts: CUT, lOpts: CUT });
  S.W.am.saturated = () => false; S.Ln.am.saturated = () => false;
  S.ids = []; for (let k = 10; k < 13; k++) S.ids.push(await S.stamp(S.Ln, k, 20_000));   // three bodies at the root that will yield; several frames
  S.wRole.subscribers.set(SUB, { since: 0, lastRenewed: S.fab.clock });
  S.tHex = idHex(S.Lt.topicId);
  // one body of the export, as the old root would replicate it
  S.replicaOf = (i) => S.Ln.am._syncSnapshot(S.lRole).msgs.find((m) => m.msgId === S.ids[i]);
  S.replicate = async (i) => {
    await S.W.handlers.get('pubsub:replicate')({ topicId: S.tHex, from: idHex(S.lId), msgs: [S.replicaOf(i)], dels: [] }, { targetId: S.wId, isTerminal: true, hopCount: 1, fromId: idHex(S.lId) });
    if (S.W.am._ingestIdle) await S.W.am._ingestIdle();
  };
  S.deliveredTo = (id) => S.W.routed.filter((j) => j.type === 'pubsub:deliver' && idHex(j.target).toLowerCase() === SUB && JSON.stringify(j.payload).includes(id)).length;
  S.end = () => ({ wRoot: S.W.am.axonRoles.get(S.Lt.topicId)?.isRoot === true, lRoot: S.Ln.am.axonRoles.get(S.Lt.topicId)?.isRoot === true, held: S.ids.map((id) => S.wRole.cacheIds.has(id)), n: S.wRole.cache.length, unique: new Set(S.wRole.cache.map((c) => c.msgId)).size, delivered: S.ids.map((id) => S.deliveredTo(id)), admitted: S.logs(S.W, 'merge-admitted')[0]?.ctx ?? null, applied: S.logs(S.W, 'merge-frame-applied').length, violated: S.logs(S.W, 'merge-admission-violated').length });
  return S;
}
console.log('fence_replica_beside_handover: one body of the export arrives as a replica, before the header and after it');

{ // 0 control: no replica
  const S = await mk('rbh-control');
  await S.trigger();
  const e = S.end();
  check('0 CONTROL, no replica: the round admits three bodies with none shared, the new root ends as the only root holding the three ids once each, and the seated subscriber is sent each body once',
    e.wRoot && !e.lRoot && e.admitted?.shared === 0 && e.admitted?.netBodies === 3 && e.held.every(Boolean) && e.n === 3 && e.unique === 3 && e.delivered.every((d) => d === 1) && e.violated === 0, JSON.stringify(e));
}
{ // 1 the replica lands BEFORE the header
  const S = await mk('rbh-before');
  await S.replicate(0);
  const mid = { held: S.wRole.cacheIds.has(S.ids[0]), wRoot: S.wRole.isRoot === true, lRoot: S.lRole.isRoot === true, delivered: S.deliveredTo(S.ids[0]) };
  await S.trigger();
  const e = S.end();
  check('1 BEFORE THE HEADER: a replica of one export body reaches the new root while both are root. It is unioned in, both keep their claims (UNION_AT_ROOT), and the subscriber is sent it once. The round that follows is admitted with that body counted as SHARED: shared 1, net-new 2. It completes: one root, exactly the three ids once each, and the subscriber has been sent each body ONCE, the replicated one included',
    mid.held && mid.wRoot && mid.lRoot && mid.delivered === 1 && e.wRoot && !e.lRoot && e.admitted?.shared === 1 && e.admitted?.netBodies === 2 && e.held.every(Boolean) && e.n === 3 && e.unique === 3 && e.delivered.every((d) => d === 1) && e.violated === 0,
    JSON.stringify({ mid, e }));
}
{ // 2 the replica lands AFTER the header, before the frame that carries the same body
  const S = await mk('rbh-after');
  let held = null, injected = false;
  await S.fab.settle();                                             // installs the tap hook
  // hold the first DATA frame of the export (a replay-up with messages) until the replica has landed
  S.fab.tap = (j) => { if (!injected && j.type === 'pubsub:replayup' && Array.isArray(j.payload?.msgs) && j.payload.msgs.length > 0 && typeof j.payload.corr === 'string') { held = j; return null; } return j; };
  await S.trigger();
  const admittedFirst = S.logs(S.W, 'merge-admitted')[0]?.ctx ?? null;
  const carried = held ? held.payload.msgs.map((m) => m.msgId) : [];
  const idx = S.ids.findIndex((id) => carried.includes(id));        // a body that the held frame carries
  const before = { admitted: !!admittedFirst, heldFrame: !!held, wHasIt: idx >= 0 && S.wRole.cacheIds.has(S.ids[idx]) };
  injected = true; S.fab.tap = null;
  if (idx >= 0) await S.replicate(idx);
  const afterReplica = { wHasIt: idx >= 0 && S.wRole.cacheIds.has(S.ids[idx]), delivered: idx >= 0 ? S.deliveredTo(S.ids[idx]) : null };
  if (held) S.fab.queue.push(held);                                 // now the frame that carries the same body
  await S.fab.settle();
  const e = S.end();
  check('2 AFTER THE HEADER, BEFORE ITS FRAME: the round is admitted counting all three bodies as new (shared 0, net-new 3). Then a replica of a body the first data frame carries lands at the new root and is delivered once. The held frame follows and adds nothing for that id. The round completes with no admission violation: one root, exactly the three ids once each, and the subscriber has been sent each body ONCE',
    before.admitted && before.heldFrame && idx >= 0 && before.wHasIt === false && admittedFirst.shared === 0 && admittedFirst.netBodies === 3 && afterReplica.wHasIt === true && afterReplica.delivered === 1
    && e.wRoot && !e.lRoot && e.held.every(Boolean) && e.n === 3 && e.unique === 3 && e.delivered.every((d) => d === 1) && e.violated === 0,
    JSON.stringify({ before, admittedFirst, idx, afterReplica, e }));
}
console.log(`\nfence_replica_beside_handover: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
