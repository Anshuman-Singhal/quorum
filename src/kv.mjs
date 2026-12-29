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

  // FNV-1a 32-bit hash over the JSON of the sorted [key, value] pairs.
  // Hashing "key=value" lines run together would collide for different
  // data: {a: 1, b: 2} and {"a=1b": 2} both flatten to "a=1b=2".
  digest() {
    const entries = [...this.map.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    const text = JSON.stringify(entries);
    let h = 0x811c9dc5;
    for (let i = 0; i < text.length; i++) {
      h ^= text.charCodeAt(i);
      h = Math.imul(h, 0x01000193) >>> 0;
    }
    return h.toString(16).padStart(8, '0');
  }
}
