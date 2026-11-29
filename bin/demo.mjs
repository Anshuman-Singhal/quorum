// bin/demo.mjs
// Scripted Raft fault-injection demo on a fixed seed. Runs entirely on the
// virtual clock, so it finishes in seconds and is reproducible.
//
// Scenario: 5 nodes elect a leader, take 3 writes, then the leader is
// partitioned into a minority of one. The majority elects a new leader and
// keeps serving writes; the isolated stale leader cannot commit. The partition
// heals, the old leader steps down, and every node converges to the same log
// and the same key-value state.

import { Cluster } from '../src/cluster.mjs';

const SEED = 4242;
const cluster = new Cluster({ n: 5, seed: SEED });
let failures = 0;
let lastEventIdx = 0;

function line(s = '') {
  console.log(s);
}

function events() {
  const fresh = cluster.events.slice(lastEventIdx);
  lastEventIdx = cluster.events.length;
  const interesting = fresh.filter((e) => !/^node \d+ committed index/.test(e.msg));
  for (const e of interesting) {
    console.log(`  [t=${String(e.t).padStart(5)}ms] ${e.msg}`);
  }
}

function check(name, cond) {
  console.log(`  ${cond ? 'ok  ' : 'FAIL'}  ${name}`);
  if (!cond) failures += 1;
}

function digests() {
  const s = cluster.state();
  return cluster.ids.map((id) => `${id}:${s.nodes[id].kvDigest}`).join('  ');
}

function logLengths() {
  const s = cluster.state();
  return cluster.ids.map((id) => `${id}:${s.nodes[id].logLength}`).join('  ');
}

line('quorum: Raft consensus from scratch (5 nodes, deterministic virtual clock)');
line(`seed=${SEED}, election timeout 150-300ms, heartbeat 50ms, latency 1-5ms`);
line();

// Phase 1: leader election.
line('phase 1: leader election');
const electMs = cluster.runUntil(() => cluster.currentLeaderId() !== null, 5000);
const leader1 = cluster.currentLeaderId();
events();
line(`  leader elected: node ${leader1} after ${electMs}ms virtual time`);
check('exactly one leader', cluster.ids.filter((id) => {
  const r = cluster.nodes.get(id);
  return r.alive && r.node.role === 'leader';
}).length === 1);
line();

// Phase 2: three client writes, all nodes converge.
line('phase 2: client writes through the leader');
for (const [k, v] of [['alpha', '1'], ['beta', '2'], ['gamma', '3']]) {
  const res = cluster.clientWrite(k, v);
  line(`  set ${k}=${v} -> ${res.ok ? `committed at index ${res.index} by leader ${res.leader}` : `FAILED (${res.reason})`}`);
  check(`write ${k} committed`, res.ok === true);
}
// Replication to followers lags the leader's commit by a heartbeat or two,
// so wait for every node to converge before comparing digests.
cluster.runUntil(() => {
  const dd = cluster.ids.map((id) => cluster.state().nodes[id].kvDigest);
  return dd.every((x) => x === dd[0]);
}, 3000);
events();
line(`  kv digests per node:  ${digests()}`);
const d0 = cluster.state().nodes[leader1].kvDigest;
check('all nodes hold identical data', cluster.ids.every((id) => cluster.state().nodes[id].kvDigest === d0));
line();

// Phase 3: partition the leader into a minority of one.
line('phase 3: partition the leader away (minority of 1 vs majority of 4)');
const rest = cluster.ids.filter((id) => id !== leader1);
cluster.partition([leader1], rest);
const reelectMs = cluster.runUntil(
  () => cluster.currentLeaderId() !== null && cluster.currentLeaderId() !== leader1,
  8000,
);
const leader2 = cluster.currentLeaderId();
events();
line(`  new leader on the majority side: node ${leader2} after ${reelectMs}ms`);
check('majority side elected a new leader', leader2 !== null && leader2 !== leader1);
line();

// Phase 4: writes on the majority side succeed; the isolated node cannot commit.
line('phase 4: writes during the partition');
const w1 = cluster.clientWrite('delta', '4');
line(`  set delta=4 via current leader -> ${w1.ok ? `committed by leader ${w1.leader}` : `FAILED (${w1.reason})`}`);
check('majority-side write commits', w1.ok === true);

const staleBefore = cluster.nodes.get(leader1).node.commitIndex;
const w2 = cluster.clientWrite('stale', 'X', { nodeId: leader1, timeoutMs: 2000 });
const staleAfter = cluster.nodes.get(leader1).node.commitIndex;
line(`  set stale=X sent directly to isolated node ${leader1} -> ${w2.ok ? 'committed (unexpected)' : `FAILED (${w2.reason})`}`);
check('isolated leader cannot commit (no quorum)', w2.ok === false && staleAfter === staleBefore);

const follower = rest.find((id) => id !== leader2);
const w3 = cluster.clientWrite('nope', '0', { nodeId: follower, timeoutMs: 1000 });
line(`  set nope=0 sent to follower ${follower} -> ${w3.ok ? 'accepted (unexpected)' : `rejected, leaderHint=${w3.leaderHint}`}`);
check('follower rejects with a leader hint', w3.ok === false && w3.leaderHint === leader2);
events();
line();

// Phase 5: heal, the old leader steps down, everything converges.
line('phase 5: heal the partition');
cluster.heal();
const healMs = cluster.runUntil(() => {
  const s = cluster.state();
  const target = s.nodes[leader2].kvDigest;
  return cluster.ids.every((id) => s.nodes[id].alive && s.nodes[id].kvDigest === target)
    && cluster.nodes.get(leader1).node.role !== 'leader';
}, 15000);
events();
line(`  converged after ${healMs}ms virtual time`);
line(`  kv digests per node:  ${digests()}`);
line(`  log lengths per node: ${logLengths()}`);
const s = cluster.state();
const dig = s.nodes[leader2].kvDigest;
check('old leader stepped down', cluster.nodes.get(leader1).node.role !== 'leader');
check('every node has the same kv digest', cluster.ids.every((id) => s.nodes[id].kvDigest === dig));
const logs = cluster.ids.map((id) => JSON.stringify(cluster.nodes.get(id).node.log.map((e) => [e.term, e.op])));
check('every node has identical log contents', logs.every((l) => l === logs[0]));
check('exactly one leader after healing', cluster.ids.filter((id) => {
  const r = cluster.nodes.get(id);
  return r.alive && r.node.role === 'leader';
}).length === 1);
check('committed keys survived', cluster.get('alpha') === '1' && cluster.get('delta') === '4');
check('uncommitted minority write was discarded', cluster.get('stale') === undefined);
line();

line(failures === 0 ? 'PASS: all assertions held' : `FAIL: ${failures} assertion(s) failed`);
process.exit(failures === 0 ? 0 : 1);
