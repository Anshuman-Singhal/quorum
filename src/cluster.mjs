// src/cluster.mjs
// Wires Raft nodes, the deterministic network, the virtual clock, and one
// KV state machine per node. Fault injection (partitions, crashes) and client
// writes go through here. Everything is driven by the virtual clock, so the
// same seed always produces the same run.

import { RaftNode } from './raft.mjs';
import { Network, mulberry32 } from './net.mjs';
import { KVStore } from './kv.mjs';

export class Cluster {
  // dropProb is the chance the network drops any single message. It draws
  // from the shared RNG, so a run with drops is still reproducible from the
  // seed; the default of 0 keeps existing scenarios byte-for-byte identical.
  constructor({ n = 5, seed = 1, ids = null, dropProb = 0 } = {}) {
    if (!(dropProb >= 0 && dropProb <= 1)) {
      throw new RangeError(`dropProb must be between 0 and 1, got ${dropProb}`);
    }
    this.seed = seed;
    this.rng = mulberry32(seed); // single shared RNG: one deterministic draw order
    this.now = 0;
    this.ids = ids || Array.from({ length: n }, (_, i) => i + 1);
    this.net = new Network(this.rng, { dropProb });
    this.nodes = new Map(); // id -> {node, kv, alive, persisted}
    for (const id of this.ids) {
      const peers = this.ids.filter((x) => x !== id);
      this.nodes.set(id, {
        node: new RaftNode(id, peers, this.rng),
        kv: new KVStore(),
        alive: true,
        persisted: null,
      });
    }
    this.events = [];
    this.prev = this.peek();
  }

  // One virtual step: tick every live node, deliver due messages, apply ops.
  step(dtMs = 10) {
    this.now += dtMs;
    for (const [, rec] of this.nodes) {
      if (!rec.alive) continue;
      for (const m of rec.node.tick(this.now)) {
        this.net.send(m.from, m.to, m, this.now);
      }
    }
    for (const d of this.net.step(this.now)) {
      const rec = this.nodes.get(d.to);
      if (!rec || !rec.alive) continue;
      for (const r of rec.node.receive(d.msg, this.now)) {
        this.net.send(r.from, r.to, r, this.now);
      }
    }
    for (const [, rec] of this.nodes) {
      if (!rec.alive) continue;
      for (const a of rec.node.drainApplied()) {
        rec.kv.apply(a.op);
      }
    }
    this.detectTransitions();
  }

  // Step until fn() is true or maxMs of virtual time passes. Returns elapsed.
  runUntil(fn, maxMs = 5000, dtMs = 10) {
    const start = this.now;
    while (!fn() && this.now - start < maxMs) this.step(dtMs);
    return this.now - start;
  }

  // The "current" leader is the live leader with the highest term. After a
  // partition each side may have a leader, but only the highest-term one can
  // hold a majority, so it is the one a retrying client would find.
  currentLeaderId() {
    let best = null;
    let bestTerm = -1;
    for (const id of this.ids) {
      const rec = this.nodes.get(id);
      if (rec.alive && rec.node.role === 'leader' && rec.node.currentTerm > bestTerm) {
        best = id;
        bestTerm = rec.node.currentTerm;
      }
    }
    return best;
  }

  // Client write. Routes to the leader unless nodeId targets a specific node.
  // Waits (virtually) for the entry to commit; a stale or isolated leader
  // that cannot reach a majority reports a commit timeout instead of hanging.
  clientWrite(key, value, { nodeId = null, timeoutMs = 3000 } = {}) {
    const target = nodeId != null ? this.nodes.get(nodeId) : this.leaderRecord();
    if (!target || !target.alive) {
      return { ok: false, reason: 'no-leader', leaderHint: this.currentLeaderId() };
    }
    const res = target.node.clientWrite({ type: 'set', key, value });
    if (!res.ok) return res; // {ok:false, leaderHint}
    const leaderId = target.node.id;
    const start = this.now;
    while (this.now - start < timeoutMs) {
      this.step(10);
      if (target.node.role !== 'leader') {
        this.log(`client write ${key} lost leadership on node ${leaderId}`);
        return { ok: false, reason: 'lost-leadership', leaderHint: target.node.knownLeader };
      }
      if (target.node.commitIndex >= res.index) {
        this.log(`client set ${key}=${JSON.stringify(value)} committed at index ${res.index} (leader ${leaderId})`);
        return { ok: true, committed: true, index: res.index, leader: leaderId };
      }
    }
    this.log(`client set ${key} on node ${leaderId} timed out: no quorum to commit`);
    return { ok: false, reason: 'commit-timeout', leaderHint: target.node.knownLeader ?? leaderId };
  }

  clientDelete(key, opts = {}) {
    const target = opts.nodeId != null ? this.nodes.get(opts.nodeId) : this.leaderRecord();
    if (!target || !target.alive) {
      return { ok: false, reason: 'no-leader', leaderHint: this.currentLeaderId() };
    }
    const res = target.node.clientWrite({ type: 'delete', key });
    if (!res.ok) return res;
    const leaderId = target.node.id;
    const start = this.now;
    const timeoutMs = opts.timeoutMs ?? 3000;
    while (this.now - start < timeoutMs) {
      this.step(10);
      if (target.node.commitIndex >= res.index) return { ok: true, committed: true, index: res.index, leader: leaderId };
    }
    return { ok: false, reason: 'commit-timeout', leaderHint: target.node.knownLeader ?? leaderId };
  }

  // Read a key from any live node (used to verify committed reads converge).
  get(key, nodeId = null) {
    const ids = nodeId != null ? [nodeId] : this.ids;
    for (const id of ids) {
      const rec = this.nodes.get(id);
      if (rec && rec.alive) return rec.kv.get(key);
    }
    return undefined;
  }

  // --- fault injection ---

  partition(idsA, idsB) {
    this.net.partition(idsA, idsB);
    this.log(`partition: [${idsA.join(',')}] isolated from [${idsB.join(',')}]`);
  }

  heal() {
    this.net.heal();
    for (const [, rec] of this.nodes) {
      if (!rec.alive) this.restartNode(rec.node.id);
    }
    this.log('partition healed (crashed nodes restarted)');
  }

  crash(id) {
    const rec = this.nodes.get(id);
    if (!rec || !rec.alive) return;
    rec.persisted = {
      currentTerm: rec.node.currentTerm,
      votedFor: rec.node.votedFor,
      log: rec.node.log.map((e) => ({ term: e.term, index: e.index, op: { ...e.op } })),
    };
    rec.alive = false;
    this.net.crashed.add(id);
    this.log(`node ${id} crashed (term ${rec.persisted.currentTerm}, log length ${rec.persisted.log.length})`);
  }

  restart(id) {
    const rec = this.nodes.get(id);
    if (!rec || rec.alive) return;
    this.restartNode(id);
  }

  restartNode(id) {
    const rec = this.nodes.get(id);
    const peers = this.ids.filter((x) => x !== id);
    const node = new RaftNode(id, peers, this.rng);
    node.restore(rec.persisted || { currentTerm: 0, votedFor: null, log: [] }, this.now);
    rec.node = node;
    rec.kv = new KVStore(); // volatile state resets: rebuild by re-applying the log
    rec.alive = true;
    rec.persisted = null;
    this.net.crashed.delete(id);
    this.log(`node ${id} restarted (term ${node.currentTerm}, log length ${node.log.length})`);
  }

  // JSON-serializable snapshot for the dashboard and tests.
  state() {
    const nodes = {};
    for (const id of this.ids) {
      const rec = this.nodes.get(id);
      const n = rec.node;
      nodes[id] = {
        id,
        role: rec.alive ? n.role : 'crashed',
        term: n.currentTerm,
        logLength: n.log.length,
        commitIndex: n.commitIndex,
        lastApplied: n.lastApplied,
        kvSize: rec.kv.size,
        kvDigest: rec.kv.digest(),
        alive: rec.alive,
        leaderHint: rec.alive ? n.knownLeader : null,
      };
    }
    return {
      now: this.now,
      seed: this.seed,
      leader: this.currentLeaderId(),
      partitioned: this.net.partitionSets !== null,
      nodes,
      events: this.events.slice(-60),
    };
  }

  log(msg) {
    this.events.push({ t: this.now, msg });
  }

  // --- internals ---

  leaderRecord() {
    const id = this.currentLeaderId();
    return id === null ? null : this.nodes.get(id);
  }

  peek() {
    const s = {};
    for (const id of this.ids) {
      const rec = this.nodes.get(id);
      s[id] = {
        role: rec.alive ? rec.node.role : 'crashed',
        term: rec.node.currentTerm,
        commitIndex: rec.node.commitIndex,
      };
    }
    return s;
  }

  detectTransitions() {
    const cur = this.peek();
    for (const id of this.ids) {
      const p = this.prev[id];
      const c = cur[id];
      if (p.role !== c.role) {
        if (c.role === 'leader') this.log(`node ${id} became leader (term ${c.term})`);
        else if (p.role === 'leader') this.log(`node ${id} stepped down (term ${c.term})`);
        else this.log(`node ${id} became ${c.role} (term ${c.term})`);
      } else if (p.term !== c.term) {
        this.log(`node ${id} moved to term ${c.term}`);
      }
      if (c.commitIndex > p.commitIndex) {
        this.log(`node ${id} committed index ${c.commitIndex}`);
      }
    }
    this.prev = cur;
  }
}
