// src/raft.mjs
// Pure Raft consensus node. No timers, no IO, no randomness of its own.
// The cluster drives time through tick(nowMs) and delivers RPCs through
// receive(msg, nowMs); both return the outbound messages the node wants sent.
// All randomness (election timeouts) comes from an injected RNG so a whole
// cluster simulation is fully deterministic given a seed.
//
// Log entries are {term, index, op} with 1-based indices. Persistent state
// (currentTerm, votedFor, log) survives crashes; volatile state is rebuilt.

export const ELECTION_TIMEOUT_MIN = 150;   // ms
export const ELECTION_TIMEOUT_JITTER = 150; // actual timeout: 150 + rng() * 150
export const HEARTBEAT_INTERVAL = 50;      // ms between leader heartbeats

export class RaftNode {
  constructor(id, peers, rng) {
    this.id = id;
    this.peers = peers; // ids of the other nodes
    this.rng = rng;

    // Persistent state: must survive a crash.
    this.currentTerm = 0;
    this.votedFor = null;
    this.log = [];

    // Leader id this node last heard from (used as a client redirect hint).
    this.knownLeader = null;

    this.resetVolatile(0);
    this.appliedQueue = [];
  }

  // Rebuild volatile state (used at construction and after a crash/restart).
  resetVolatile(now) {
    this.role = 'follower';
    this.commitIndex = 0;
    this.lastApplied = 0;
    this.nextIndex = {};  // leader-only: next log index to send each peer
    this.matchIndex = {}; // leader-only: highest replicated index per peer
    this.votesGranted = new Set(); // candidate-only
    this.nextHeartbeat = now + HEARTBEAT_INTERVAL;
    this.resetElectionTimer(now);
  }

  resetElectionTimer(now) {
    this.electionDeadline =
      now + ELECTION_TIMEOUT_MIN + Math.floor(this.rng() * ELECTION_TIMEOUT_JITTER);
  }

  // Restore persistent state after a crash; volatile state starts fresh.
  restore(persisted, now) {
    this.currentTerm = persisted.currentTerm;
    this.votedFor = persisted.votedFor;
    this.log = persisted.log.map((e) => ({ term: e.term, index: e.index, op: { ...e.op } }));
    this.knownLeader = null;
    this.appliedQueue = [];
    this.resetVolatile(now);
  }

  lastLogIndex() {
    return this.log.length;
  }

  lastLogTerm() {
    return this.log.length === 0 ? 0 : this.log[this.log.length - 1].term;
  }

  // Advance the node's timers. Returns outbound messages to send.
  tick(now) {
    const out = [];
    if (this.role === 'leader') {
      if (now >= this.nextHeartbeat) {
        this.nextHeartbeat = now + HEARTBEAT_INTERVAL;
        for (const p of this.peers) out.push(this.appendEntriesMsg(p));
      }
      this.tryAdvanceCommit();
    } else if (now >= this.electionDeadline) {
      out.push(...this.startElection(now));
    }
    this.applyCommitted();
    return out;
  }

  // Handle one incoming RPC. Returns outbound reply messages.
  receive(msg, now) {
    const out = [];

    // Any message from a higher term forces us to step down and catch up.
    if (msg.term > this.currentTerm) {
      this.currentTerm = msg.term;
      this.role = 'follower';
      this.votedFor = null;
      this.resetElectionTimer(now);
    }

    if (msg.type === 'RequestVote') {
      let granted = false;
      if (msg.term === this.currentTerm) {
        const candidateUpToDate =
          msg.lastLogTerm > this.lastLogTerm() ||
          (msg.lastLogTerm === this.lastLogTerm() && msg.lastLogIndex >= this.lastLogIndex());
        if ((this.votedFor === null || this.votedFor === msg.candidateId) && candidateUpToDate) {
          granted = true;
          this.votedFor = msg.candidateId;
          this.resetElectionTimer(now);
        }
      }
      out.push({
        type: 'RequestVoteResponse',
        from: this.id,
        to: msg.from,
        term: this.currentTerm,
        voteGranted: granted,
      });
    } else if (msg.type === 'AppendEntries') {
      let success = false;
      let matchIndex = 0;
      if (msg.term === this.currentTerm) {
        // A current-term leader exists: we are a follower now.
        if (this.role !== 'follower') {
          this.role = 'follower';
          this.votedFor = null;
        }
        this.knownLeader = msg.leaderId;
        this.resetElectionTimer(now);

        // Consistency check: our log must contain prevLogIndex with prevLogTerm.
        const prev = this.log[msg.prevLogIndex - 1]; // 1-based; index 0 is "before start"
        if (msg.prevLogIndex === 0 || (prev && prev.term === msg.prevLogTerm)) {
          success = true;
          let idx = msg.prevLogIndex;
          for (const e of msg.entries) {
            idx += 1;
            const existing = this.log[idx - 1];
            if (existing && existing.term !== e.term) {
              this.log.length = idx - 1; // truncate the conflicting suffix
            }
            if (!this.log[idx - 1]) {
              this.log.push({ term: e.term, index: idx, op: { ...e.op } });
            }
          }
          matchIndex = idx;
          if (msg.leaderCommit > this.commitIndex) {
            this.commitIndex = Math.min(msg.leaderCommit, this.log.length);
          }
        }
      }
      out.push({
        type: 'AppendEntriesResponse',
        from: this.id,
        to: msg.from,
        term: this.currentTerm,
        success,
        matchIndex,
      });
      this.applyCommitted();
    } else if (msg.type === 'RequestVoteResponse') {
      if (this.role === 'candidate' && msg.term === this.currentTerm && msg.voteGranted) {
        this.votesGranted.add(msg.from);
        const total = this.peers.length + 1;
        if (this.votesGranted.size > total / 2) {
          this.becomeLeader(now);
          for (const p of this.peers) out.push(this.appendEntriesMsg(p));
          this.nextHeartbeat = now + HEARTBEAT_INTERVAL;
        }
      }
    } else if (msg.type === 'AppendEntriesResponse') {
      if (this.role === 'leader' && msg.term === this.currentTerm) {
        const p = msg.from;
        if (msg.success) {
          this.matchIndex[p] = Math.max(this.matchIndex[p] || 0, msg.matchIndex);
          this.nextIndex[p] = this.matchIndex[p] + 1;
          this.tryAdvanceCommit();
        } else {
          // Log inconsistency on the follower: back up and retry.
          this.nextIndex[p] = Math.max(1, (this.nextIndex[p] || 1) - 1);
          out.push(this.appendEntriesMsg(p));
        }
      }
    }

    return out;
  }

  // Client-facing write. Only the leader accepts; everyone else redirects.
  clientWrite(op) {
    if (this.role !== 'leader') {
      return { ok: false, leaderHint: this.knownLeader };
    }
    const index = this.log.length + 1;
    this.log.push({ term: this.currentTerm, index, op: { ...op } });
    return { ok: true, index };
  }

  // Ops committed since the last drain, in index order, for the state machine.
  drainApplied() {
    const q = this.appliedQueue;
    this.appliedQueue = [];
    return q;
  }

  // --- internals ---

  startElection(now) {
    this.currentTerm += 1;
    this.role = 'candidate';
    this.votedFor = this.id;
    this.votesGranted = new Set([this.id]);
    this.resetElectionTimer(now);
    return this.peers.map((p) => ({
      type: 'RequestVote',
      from: this.id,
      to: p,
      term: this.currentTerm,
      candidateId: this.id,
      lastLogIndex: this.lastLogIndex(),
      lastLogTerm: this.lastLogTerm(),
    }));
  }

  becomeLeader(now) {
    this.role = 'leader';
    this.knownLeader = this.id;
    const last = this.log.length;
    for (const p of this.peers) {
      this.nextIndex[p] = last + 1;
      this.matchIndex[p] = 0;
    }
    this.nextHeartbeat = now; // send heartbeats immediately on next tick
  }

  appendEntriesMsg(p) {
    const next = this.nextIndex[p] === undefined ? this.log.length + 1 : this.nextIndex[p];
    const prevLogIndex = next - 1;
    const prevLogTerm = prevLogIndex === 0 ? 0 : this.log[prevLogIndex - 1].term;
    const entries = this.log.slice(next - 1).map((e) => ({ term: e.term, op: { ...e.op } }));
    return {
      type: 'AppendEntries',
      from: this.id,
      to: p,
      term: this.currentTerm,
      leaderId: this.id,
      prevLogIndex,
      prevLogTerm,
      entries,
      leaderCommit: this.commitIndex,
    };
  }

  // Leader only: commit the highest own-term entry replicated on a majority.
  tryAdvanceCommit() {
    if (this.role !== 'leader') return;
    const total = this.peers.length + 1;
    for (let n = this.log.length; n > this.commitIndex; n--) {
      if (this.log[n - 1].term !== this.currentTerm) continue;
      let count = 1; // the leader itself
      for (const p of this.peers) {
        if ((this.matchIndex[p] || 0) >= n) count += 1;
      }
      if (count > total / 2) {
        this.commitIndex = n;
        break;
      }
    }
    this.applyCommitted();
  }

  applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      const e = this.log[this.lastApplied - 1];
      if (e) this.appliedQueue.push({ index: e.index, op: e.op });
    }
  }
}
