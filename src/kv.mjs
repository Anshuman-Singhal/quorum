// src/kv.mjs
// The replicated state machine: a tiny key-value store. Raft guarantees every
// node applies the same ops in the same order; this class turns those ops into
// state. The digest is a hash over the sorted entries, so two nodes with equal
// digests hold identical data (used to check convergence after partitions).

export class KVStore {
  constructor() {
    this.map = new Map();
  }

  apply(op) {
    if (op.type === 'set') {
      this.map.set(op.key, op.value);
    } else if (op.type === 'delete') {
      this.map.delete(op.key);
    }
  }

  get(key) {
    return this.map.get(key);
  }

  get size() {
    return this.map.size;
  }

  snapshot() {
    return Object.fromEntries([...this.map.entries()].sort());
  }

  // FNV-1a 32-bit hash over "key=json(value)" lines, sorted by key.
  digest() {
    const lines = [...this.map.entries()]
      .map(([k, v]) => `${k}=${JSON.stringify(v)}`)
      .sort();
    let h = 0x811c9dc5;
    for (const line of lines) {
      for (let i = 0; i < line.length; i++) {
        h ^= line.charCodeAt(i);
        h = Math.imul(h, 0x01000193) >>> 0;
      }
    }
    return h.toString(16).padStart(8, '0');
  }
}
