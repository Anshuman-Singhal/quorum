# quorum

Raft distributed consensus, implemented from scratch in Node.js: five nodes elect a leader, replicate a log, and serve a fault-tolerant key-value store. No dependencies, no network, no API keys. Every run happens on a deterministic virtual clock, so the same seed always produces the same election, the same partition behavior, the same everything.

**Deep dive:** [DEEP-DIVE.md](DEEP-DIVE.md) explains the internals in full: how a step of the virtual clock moves messages, the commit rule and why it only counts current-term entries, how a restarted node rebuilds its store by replaying its log, where determinism comes from, what the tests do and do not establish, and the known limitations.

## What it does

- **A real Raft implementation** (`src/raft.mjs`): leader election with randomized timeouts, log replication with consistency checks, commit rules, and step-down on higher terms. Pure logic, no timers or IO.
- **A deterministic network simulator** (`src/net.mjs`): seeded latency, drop probability (wired through `Cluster` as `dropProb`), network partitions, and node crashes, all reproducible.
- **A replicated key-value store** (`src/kv.mjs`): the state machine every node applies the committed log to, with a content hash (digest) so you can verify convergence at a glance.
- **A scripted fault-injection demo** (`bin/demo.mjs`): elects a leader, writes keys, partitions the leader into a minority of one, shows the majority re-electing and serving writes while the isolated node cannot commit, heals the partition, and proves every node converges to identical logs and data. Ends with PASS/FAIL assertions.
- **A live dashboard** (`web/`): node cards (role, term, log length, commit index, digest), a scrolling event log, and buttons to partition the leader, crash the leader, heal, write, and reset.
- **20 deterministic tests** (`tests/raft.test.mjs`): election safety, log matching, minority write rejection, crash recovery, post-heal convergence, random message drops, and seed reproducibility.

## Why it matters

Consensus is the load-bearing idea under almost every system a forward deployed engineer touches: etcd keeping Kubernetes config consistent, CockroachDB and TiDB ordering writes across regions, Kafka ISR sets deciding what "durable" means. This project shows I did not just read the Raft paper, I built the thing, including the parts textbooks gloss over: what a stale leader does when it cannot reach a quorum, how a restarted node catches up without double-applying state, and why a commit rule must only advance on the leader's own term. The deterministic virtual clock is the engineering move that makes it portfolio-grade instead of a toy: fault scenarios that would be flaky timing-dependent nightmares in real time become exact, repeatable, testable scripts.

## How Raft works here

- **Election**: followers with no leader heartbeat for 150-300ms (randomized per node) become candidates, increment the term, vote for themselves, and request votes. Strict majority wins; losers time out and try a higher term.
- **Replication**: the leader sends AppendEntries (heartbeats plus log entries) every 50ms. Followers reject when `prevLogIndex`/`prevLogTerm` do not match, so the leader backs up `nextIndex` and retries until logs align.
- **Commit**: the leader advances `commitIndex` only for entries from its own term once a majority has replicated them, then every node applies committed entries to its KV store in index order.
- **Safety**: any node seeing a higher term steps down immediately; votes require an up-to-date log; a partitioned minority leader can append but never commit, and its uncommitted entries are overwritten after healing.
- **Determinism**: one seeded RNG drives timeouts and latency, the network delivers in a fixed order, and time only moves when the cluster steps, so `seed=4242` always replays the identical run.

## Run it

Requires Node 18 or newer. Zero dependencies, nothing to install.

```bash
# full verification: tests, then the scripted demo (under 30 seconds)
bash demo.sh

# tests only (20 tests)
node --test tests/raft.test.mjs

# scripted fault-injection demo only
npm run demo

# live dashboard at http://localhost:4174
npm run dashboard
```

The demo prints a timestamped timeline and finishes with `PASS: all assertions held`. The dashboard auto-polls every 500ms; try "partition leader", then "heal network", and watch the stale leader step down as digests converge.

## Tech stack

Node.js ES modules, no dependencies, no build step. `node:test` and `node:assert` for tests, the Node `http` module for the dashboard server, vanilla JS and CSS for the dashboard page. A from-scratch mulberry32 PRNG and FNV-1a hash are the only "libraries", both written inline.

## What a recruiter should notice

First, correctness under faults, not just the happy path: the tests and demo prove single-leader-per-term, no committed write ever lost, and full convergence after partitions and crashes. Second, the deterministic simulation design: injecting the clock and the RNG turns distributed-systems testing from flaky to exact, which is the same approach used by FoundationDB's and TigerBeetle's simulators. Third, restraint: under 1,400 lines of readable code with zero dependencies, because the point is understanding the algorithm, not configuring a framework.

## Layout

```
src/raft.mjs      pure Raft node (states, RPCs, commit rules)
src/net.mjs       deterministic network (latency, drops, partitions, crashes)
src/kv.mjs        replicated key-value state machine with digests
src/cluster.mjs   wiring: clock, fault injection, client writes, snapshots
bin/demo.mjs      scripted fault-injection demo with PASS/FAIL assertions
web/server.mjs    dashboard server (GET /api/state, POST /api/control)
web/index.html    self-contained dashboard page (vanilla JS, dark theme)
tests/raft.test.mjs  20 deterministic tests
demo.sh           runs tests then the demo, exits non-zero on failure
DEEP-DIVE.md      the long explanation: internals, tradeoffs, limits
```
