// tests/raft.test.mjs
// Deterministic Raft tests (node:test + node:assert). Every cluster runs on a
// fixed seed and the virtual clock, so these are fully reproducible.

import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Cluster } from '../src/cluster.mjs';
import { RaftNode } from '../src/raft.mjs';
import { mulberry32 } from '../src/net.mjs';
import { KVStore } from '../src/kv.mjs';

function liveLeaders(c) {
  return c.ids.filter((id) => {
    const r = c.nodes.get(id);
    return r.alive && r.node.role === 'leader';
  });
}

function elect(c, maxMs = 5000) {
  c.runUntil(() => c.currentLeaderId() !== null, maxMs);
  const leader = c.currentLeaderId();
  // Let the first heartbeats propagate so every node knows the leader.
  c.runUntil(() => c.ids.every((id) => {
    const r = c.nodes.get(id);
    return !r.alive || r.node.knownLeader === leader;
  }), 2000);
  return c.currentLeaderId();
}

function digests(c) {
  return c.ids.map((id) => c.state().nodes[id].kvDigest);
}

function logContents(c) {
  return c.ids.map((id) =>
    JSON.stringify(c.nodes.get(id).node.log.map((e) => [e.term, e.op])),
  );
}

// Step until every node holds identical logs and data (only valid when the
// network is whole: replication lag is real, so convergence is not instant).
function settle(c, maxMs = 5000) {
  c.runUntil(() => {
    const d = digests(c);
    const logs = logContents(c);
    return d.every((x) => x === d[0]) && logs.every((x) => x === logs[0]);
  }, maxMs);
  const d = digests(c);
  assert.ok(d.every((x) => x === d[0]), 'nodes did not converge');
}

describe('leader election', () => {
  it('elects exactly one leader', () => {
    const c = new Cluster({ n: 5, seed: 7 });
    const leader = elect(c);
    assert.notEqual(leader, null);
    assert.equal(liveLeaders(c).length, 1);
  });

  it('leader is stable with no faults (no re-elections)', () => {
    const c = new Cluster({ n: 5, seed: 7 });
    elect(c);
    const elections = () => c.events.filter((e) => /became leader/.test(e.msg)).length;
    assert.equal(elections(), 1);
    c.runUntil(() => false, 10000); // 10s virtual of quiet heartbeats
    assert.equal(elections(), 1);
    assert.equal(liveLeaders(c).length, 1);
  });

  it('no term ever has two leaders, even with partitions and crashes', () => {
    const c = new Cluster({ n: 5, seed: 11 });
    const termLeader = new Map();
    const note = () => {
      for (const e of c.events) {
        const m = e.msg.match(/^node (\d+) became leader \(term (\d+)\)$/);
        if (m) {
          const [, id, term] = m;
          if (termLeader.has(term)) {
            assert.equal(termLeader.get(term), id, `two leaders in term ${term}`);
          }
          termLeader.set(term, id);
        }
      }
      // While partitioned, each side legitimately has its own leader; the
      // invariant is one leader per term, checked above.
      if (!c.state().partitioned) {
        assert.ok(liveLeaders(c).length <= 1, 'more than one live leader at once');
      }
    };
    const l1 = elect(c);
    note();
    const rest = c.ids.filter((id) => id !== l1);
    c.partition([l1], rest);
    c.runUntil(() => { note(); return c.currentLeaderId() !== null && c.currentLeaderId() !== l1; }, 8000);
    const l2 = c.currentLeaderId();
    assert.notEqual(l2, l1);
    note();
    c.crash(l2);
    // The partitioned old leader l1 still calls itself leader, so look for a
    // leader specifically among the surviving majority-side nodes.
    const side = rest.filter((id) => id !== l2);
    const sideLeader = () => side.find((id) => {
      const r = c.nodes.get(id);
      return r.alive && r.node.role === 'leader';
    }) ?? null;
    c.runUntil(() => { note(); return sideLeader() !== null; }, 8000);
    const l3 = sideLeader();
    assert.notEqual(l3, null);
    assert.notEqual(l3, l1);
    note();
    c.heal();
    // After healing, the stale leader must step down on first contact with the
    // higher-term leader: the cluster reconverges to exactly one leader.
    // (The two-leader window right after healing is expected: the stale
    // leader has not heard the news yet. The per-term invariant below is what
    // must hold at all times.)
    c.runUntil(() => liveLeaders(c).length === 1, 15000);
    settle(c, 15000);
    note();
    assert.ok(termLeader.size >= 3, `expected several terms, saw ${termLeader.size}`);
    assert.equal(liveLeaders(c).length, 1);
  });
});

describe('client writes', () => {
  it('commits a write and replicates it to every node', () => {
    const c = new Cluster({ n: 5, seed: 21 });
    elect(c);
    const res = c.clientWrite('k', 'v');
    assert.equal(res.ok, true);
    assert.equal(res.committed, true);
    settle(c);
    const d = digests(c);
    assert.ok(d.every((x) => x === d[0]), 'digests diverged');
    for (const id of c.ids) assert.equal(c.get('k', id), 'v');
  });

  it('a write to a follower returns not-leader with a hint', () => {
    const c = new Cluster({ n: 5, seed: 21 });
    const leader = elect(c);
    const follower = c.ids.find((id) => id !== leader);
    const res = c.clientWrite('k', 'v', { nodeId: follower });
    assert.equal(res.ok, false);
    assert.equal(res.leaderHint, leader);
  });

  it('applies entries in write order on every node', () => {
    const c = new Cluster({ n: 5, seed: 22 });
    elect(c);
    for (let i = 1; i <= 5; i++) {
      const res = c.clientWrite(`k${i}`, `${i}`);
      assert.equal(res.ok, true);
    }
    settle(c);
    for (const id of c.ids) {
      const ops = c.nodes.get(id).node.log.map((e) => e.op.key);
      assert.deepEqual(ops, ['k1', 'k2', 'k3', 'k4', 'k5']);
    }
  });

  it('delete converges on every node', () => {
    const c = new Cluster({ n: 5, seed: 23 });
    elect(c);
    assert.equal(c.clientWrite('temp', 'x').ok, true);
    const del = c.clientDelete('temp');
    assert.equal(del.ok, true);
    settle(c);
    const d = digests(c);
    assert.ok(d.every((x) => x === d[0]));
    assert.equal(c.get('temp'), undefined);
  });
});

describe('fault tolerance', () => {
  it('a minority partition cannot commit new writes (commitIndex frozen)', () => {
    const c = new Cluster({ n: 5, seed: 31 });
    const l1 = elect(c);
    assert.equal(c.clientWrite('a', '1').ok, true);
    const rest = c.ids.filter((id) => id !== l1);
    c.partition([l1], rest);
    c.runUntil(() => false, 500); // let the partition take effect
    const before = c.nodes.get(l1).node.commitIndex;
    const res = c.clientWrite('stuck', '9', { nodeId: l1, timeoutMs: 2000 });
    assert.equal(res.ok, false);
    assert.equal(res.reason, 'commit-timeout');
    assert.equal(c.nodes.get(l1).node.commitIndex, before);
  });

  it('committed keys survive a leader crash and re-election', () => {
    const c = new Cluster({ n: 5, seed: 32 });
    const l1 = elect(c);
    assert.equal(c.clientWrite('durable', 'yes').ok, true);
    c.crash(l1);
    const l2 = c.runUntil(() => c.currentLeaderId() !== null, 8000);
    void l2;
    assert.notEqual(c.currentLeaderId(), null);
    assert.notEqual(c.currentLeaderId(), l1);
    const res = c.clientWrite('after', 'crash');
    assert.equal(res.ok, true);
    assert.equal(c.get('durable'), 'yes');
    assert.equal(c.get('after'), 'crash');
  });

  it('a crashed follower restarts and catches up', () => {
    const c = new Cluster({ n: 5, seed: 33 });
    elect(c);
    const follower = c.ids.find((id) => c.nodes.get(id).node.role === 'follower');
    c.crash(follower);
    for (let i = 0; i < 4; i++) assert.equal(c.clientWrite(`w${i}`, `${i}`).ok, true);
    c.restart(follower);
    c.runUntil(() => {
      const d = digests(c);
      return d.every((x) => x === d[0]);
    }, 10000);
    const d = digests(c);
    assert.ok(d.every((x) => x === d[0]), 'restarted follower did not converge');
  });

  it('after healing, all nodes converge to identical logs and digests', () => {
    const c = new Cluster({ n: 5, seed: 34 });
    const l1 = elect(c);
    assert.equal(c.clientWrite('pre', '1').ok, true);
    const rest = c.ids.filter((id) => id !== l1);
    c.partition([l1], rest);
    c.runUntil(() => c.currentLeaderId() !== null && c.currentLeaderId() !== l1, 8000);
    assert.equal(c.clientWrite('during', '2').ok, true);
    // Isolated stale leader appends an entry it can never commit.
    const bad = c.clientWrite('lost', '0', { nodeId: l1, timeoutMs: 1500 });
    assert.equal(bad.ok, false);
    c.heal();
    c.runUntil(() => {
      const d = digests(c);
      const logs = logContents(c);
      return d.every((x) => x === d[0]) && logs.every((x) => x === logs[0]);
    }, 15000);
    const d = digests(c);
    const logs = logContents(c);
    assert.ok(d.every((x) => x === d[0]), 'digests diverged after heal');
    assert.ok(logs.every((x) => x === logs[0]), 'logs diverged after heal');
    assert.equal(c.get('lost'), undefined, 'uncommitted minority write leaked into state');
    assert.equal(c.get('during'), '2');
  });
});

describe('determinism', () => {
  function scenario(seed) {
    const c = new Cluster({ n: 5, seed });
    elect(c);
    c.clientWrite('a', '1');
    c.clientWrite('b', '2');
    const l1 = c.currentLeaderId();
    const rest = c.ids.filter((id) => id !== l1);
    c.partition([l1], rest);
    c.runUntil(() => c.currentLeaderId() !== null && c.currentLeaderId() !== l1, 8000);
    c.clientWrite('c', '3');
    c.heal();
    c.runUntil(() => false, 12000);
    return JSON.stringify(c.events);
  }

  it('the same seed run twice produces the identical event sequence', () => {
    assert.equal(scenario(99), scenario(99));
  });

  it('different seeds may diverge', () => {
    assert.notEqual(scenario(99), scenario(100));
  });
});

describe('node-level safety', () => {
  it('a stale-term RequestVote does not disrupt the leader', () => {
    const c = new Cluster({ n: 5, seed: 41 });
    const leader = elect(c);
    const rec = c.nodes.get(leader);
    const termBefore = rec.node.currentTerm;
    const replies = rec.node.receive(
      {
        type: 'RequestVote', from: 99, to: leader, term: termBefore - 1,
        candidateId: 99, lastLogIndex: 0, lastLogTerm: 0,
      },
      c.now,
    );
    assert.equal(rec.node.role, 'leader');
    assert.equal(rec.node.currentTerm, termBefore);
    assert.equal(replies[0].voteGranted, false);
  });

  it('a node with a shorter log does not win a vote against an up-to-date node', () => {
    const rng = mulberry32(5);
    const a = new RaftNode(1, [2], rng);
    const b = new RaftNode(2, [1], rng);
    // Node 1 leads term 1 with an entry; node 2 has an empty log.
    a.currentTerm = 1;
    a.becomeLeader(0);
    a.clientWrite({ type: 'set', key: 'k', value: 'v' });
    const votes = b.startElection(1000); // b campaigns for term 1
    const replies = votes.flatMap((m) => a.receive(m, 1000));
    assert.ok(replies.every((r) => r.voteGranted === false));
    assert.equal(a.role, 'leader');
  });
});

describe('kv digest', () => {
  it('does not collide when entries flatten to the same text', () => {
    const a = new KVStore();
    a.apply({ type: 'set', key: 'a', value: 1 });
    a.apply({ type: 'set', key: 'b', value: 2 });
    const b = new KVStore();
    b.apply({ type: 'set', key: 'a=1b', value: 2 });
    assert.notEqual(a.digest(), b.digest());
  });
});

describe('random message drops', () => {
  it('still elects, commits, and converges with 30% of messages dropped', () => {
    const c = new Cluster({ n: 5, seed: 42, dropProb: 0.3 });
    const leader = elect(c, 10000);
    assert.notEqual(leader, null);
    const res = c.clientWrite('k', 'v', { timeoutMs: 10000 });
    assert.equal(res.ok, true);
    settle(c, 10000);
    for (const id of c.ids) assert.equal(c.get('k', id), 'v');
    assert.ok(c.net.dropped > 0, 'expected some messages to be dropped');
  });

  it('elects nobody when every message is dropped', () => {
    const c = new Cluster({ n: 5, seed: 42, dropProb: 1 });
    c.runUntil(() => false, 2000);
    assert.equal(c.currentLeaderId(), null);
    assert.equal(c.net.delivered, 0);
    assert.ok(c.net.dropped > 0);
  });

  it('is reproducible from the seed', () => {
    const run = () => {
      const c = new Cluster({ n: 5, seed: 42, dropProb: 0.3 });
      elect(c, 10000);
      c.clientWrite('k', 'v', { timeoutMs: 10000 });
      settle(c, 10000);
      return { leader: c.currentLeaderId(), dropped: c.net.dropped, digests: digests(c) };
    };
    assert.deepEqual(run(), run());
  });

  it('rejects a dropProb outside 0..1', () => {
    for (const dropProb of [-0.1, 1.5, NaN]) {
      assert.throws(() => new Cluster({ dropProb }), RangeError);
    }
  });
});
