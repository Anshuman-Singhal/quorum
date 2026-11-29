// src/net.mjs
// Deterministic in-process network. Messages get a small latency drawn from
// the seeded RNG, can be dropped with a configurable probability, are dropped
// across network partitions, and never reach crashed nodes. step(nowMs)
// delivers every due message in a deterministic order (deliver time, then a
// global sequence number), so a whole run is reproducible from its seed.

// mulberry32: small, fast, seedable PRNG. Deterministic across runs.
export function mulberry32(seed) {
  let a = seed >>> 0;
  return function () {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export class Network {
  constructor(rng, { latencyMin = 1, latencyMax = 5, dropProb = 0 } = {}) {
    this.rng = rng;
    this.latencyMin = latencyMin;
    this.latencyMax = latencyMax;
    this.dropProb = dropProb;
    this.seq = 0;
    this.inflight = [];
    this.partitionSets = null; // [Set, Set]: cross-set traffic is dropped
    this.crashed = new Set();
    this.dropped = 0;
    this.delivered = 0;
  }

  send(from, to, msg, now) {
    if (this.crashed.has(from) || this.crashed.has(to)) {
      this.dropped += 1;
      return false;
    }
    if (this.partitionSets) {
      const [a, b] = this.partitionSets;
      const crosses =
        (a.has(from) && b.has(to)) || (b.has(from) && a.has(to));
      if (crosses) {
        this.dropped += 1;
        return false;
      }
    }
    if (this.rng() < this.dropProb) {
      this.dropped += 1;
      return false;
    }
    const span = this.latencyMax - this.latencyMin + 1;
    const latency = this.latencyMin + Math.floor(this.rng() * span);
    this.inflight.push({ deliverAt: now + latency, from, to, msg, seq: this.seq++ });
    return true;
  }

  // Deliver everything due at `now`, oldest first, ties broken by sequence.
  step(now) {
    const due = [];
    const rest = [];
    for (const m of this.inflight) {
      if (m.deliverAt <= now) due.push(m);
      else rest.push(m);
    }
    this.inflight = rest;
    due.sort((x, y) => x.deliverAt - y.deliverAt || x.seq - y.seq);
    this.delivered += due.length;
    return due;
  }

  partition(idsA, idsB) {
    this.partitionSets = [new Set(idsA), new Set(idsB)];
  }

  heal() {
    this.partitionSets = null;
  }
}
