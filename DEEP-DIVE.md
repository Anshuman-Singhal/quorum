# quorum, in depth

This document explains how quorum actually works: the moving parts, the order things happen in during a run, the decisions behind the code, and the places where the implementation stops short of a production Raft. It describes the code as it is, not as the paper says it should be.

For a quick start, see the README. This file is the long version.

## What it is and why it exists

quorum is a Raft consensus implementation written from scratch in Node.js, with no dependencies. Five nodes (the count is a parameter, five is what the demo, tests, and dashboard use) elect a leader, replicate a log of writes, and apply committed writes to a small key-value store, one store per node. If the implementation is correct, every live node ends up with the same log and the same data, even after the leader is partitioned away or crashed.

It exists as a learning and demonstration artifact. Raft is usually explained with diagrams, and the diagrams skip the awkward parts: what a leader does when it can append entries but cannot commit them, how a restarted node rebuilds its state, why the commit rule has a term restriction. Building those parts is the point. The second point is testability: the whole system runs on a virtual clock inside one process, so a fault scenario is a script that produces the same result on every run, not a timing race you hope to catch.

There is no real networking, no disk, and no attempt to be a usable database. Those limits are listed plainly at the end.

## Component map

The code is four source files, a demo script, a test file, and a small web dashboard. About 650 lines live in `src/`; the rest is demo, tests, and dashboard.

| File | Responsibility |
| --- | --- |
| `src/raft.mjs` | One Raft node as pure logic. Holds term, vote, and log state, handles the two RPCs and their responses, decides elections and commits. No timers, no IO, no randomness of its own. |
| `src/net.mjs` | The seeded PRNG (mulberry32) and an in-process network: message latency, optional random drops, partitions, crashed-node filtering, deterministic delivery order. |
| `src/kv.mjs` | The state machine. A Map wrapper that applies `set` and `delete` ops, plus an FNV-1a digest over the sorted contents so two nodes can be compared with one string. |
| `src/cluster.mjs` | The wiring. Owns the virtual clock, the node records, fault injection (partition, crash, restart), client writes, event logging, and the JSON snapshot the dashboard and tests read. |
| `bin/demo.mjs` | A scripted fault-injection scenario on seed 4242 with PASS/FAIL assertions at each phase. |
| `tests/raft.test.mjs` | 20 deterministic tests in 7 groups, run with `node:test`. |
| `web/server.mjs` | Dashboard server. Steps one cluster on a real timer and exposes state and control endpoints over HTTP. |
| `web/index.html` | The dashboard page. Vanilla JS, polls state every 500ms, renders node cards and the event log. |
| `demo.sh` | Runs the tests, then the demo, and exits non-zero if either fails. |

The dependency direction is one-way: `raft.mjs` knows nothing about the network, the clock, or the KV store. `cluster.mjs` is the only file that touches all the others. That separation is deliberate, and it is what makes the node logic testable in isolation (two tests in the suite drive a `RaftNode` directly, with no cluster at all).

## How time and messages move

Nothing in quorum runs on its own. There are no real timers in the Raft code. Time advances only when `Cluster.step(dtMs)` is called, with 10ms steps as the default.

One step does four things, in this order:

1. The clock advances by `dtMs`.
2. Every live node gets a `tick(now)` call. Leaders whose heartbeat is due return AppendEntries messages for each peer. Followers and candidates whose election deadline has passed return RequestVote messages and start an election. All returned messages are handed to the network.
3. The network returns every message whose delivery time has arrived, sorted by delivery time, ties broken by a global sequence number. Each delivered message goes to the target node's `receive(msg, now)`, and any replies are handed back to the network. Replies generated here are not delivered until a later step, even if their latency would already have expired, because delivery happens once per step.
4. Each node drains its queue of newly committed ops, and the cluster applies them to that node's KV store, in index order.

`Cluster.runUntil(fn, maxMs)` is the loop most callers use: step in 10ms increments until a condition holds or the virtual time budget runs out. The demo and tests are built almost entirely from `runUntil` calls, which is why they read as timelines: do something, run until the cluster settles, check.

The dashboard is the one exception to "no real timers": `web/server.mjs` calls `cluster.step(40)` from a real 100ms interval, so virtual time runs slower than wall time and a human can watch elections happen.

## The Raft node, in detail

### State

A `RaftNode` splits its state the way the Raft paper does:

- Persistent state: `currentTerm`, `votedFor`, and `log`. Log entries are `{term, index, op}` with 1-based indices, so index 0 means "before the log starts" and is used as the sentinel in AppendEntries checks.
- Volatile state: `role` (follower, candidate, or leader), `commitIndex`, `lastApplied`, and the leader-only `nextIndex` and `matchIndex` maps. Candidates also keep a `votesGranted` set.
- `knownLeader`: the last leader this node heard from, kept only as a redirect hint for clients that write to the wrong node.

"Persistent" needs a caveat: nothing is written to disk. Persistence is simulated by `Cluster.crash()`, which snapshots the three persistent fields into memory before marking the node dead, and `restore()`, which puts them back on restart. The split still matters, because it is what restart correctness depends on: volatile state is rebuilt from scratch, and the KV store is rebuilt by re-applying the log (see "Crash and restart" below).

### Elections

A follower or candidate whose election deadline passes starts an election: it increments `currentTerm`, votes for itself, and sends RequestVote to every peer with its last log index and term.

The deadline is `now + 150 + floor(rng() * 150)`, so between 150 and 299ms of virtual time. Randomized timeouts are the standard Raft answer to split votes: if every node timed out at the same fixed interval, they would keep campaigning in lockstep and nobody would win. Here the randomness comes from the injected RNG, not from the node itself, which keeps the whole run reproducible.

A node grants its vote only when all of these hold:

- The candidate's term equals the node's current term (a higher term is handled earlier, see step-down below; a lower term is ignored).
- The node has not voted for anyone else in this term.
- The candidate's log is at least as up to date: a higher last log term wins, and on a tie the longer log wins.

That last check is what stops a node with a short or stale log from leading and later overwriting entries other nodes have. One of the node-level tests pins it down directly: a node holding an entry refuses to vote for an empty-log candidate campaigning in the same term.

A candidate becomes leader when its granted votes, itself included, exceed half the cluster size. It then sets `nextIndex` for each peer to one past its own last log index, zeroes `matchIndex`, and sends an initial AppendEntries to everyone on the next tick.

### Replication

Leaders send AppendEntries every 50ms of virtual time, and immediately in reply to a failed one. Each message carries:

- `prevLogIndex` and `prevLogTerm`: the entry just before the ones being sent. This is the consistency check.
- `entries`: every log entry from `nextIndex[peer]` to the end of the leader's log. There is no batch size limit; a far-behind follower gets the whole missing suffix in one message once the prefix matches.
- `leaderCommit`: the leader's current commit index.

Note the entries on the wire are `{term, op}` only, with no index field. The follower recomputes indices from position, starting at `prevLogIndex + 1`. That works because the log is a dense sequence with no gaps, which the consistency check enforces.

A follower accepts the message only if the term matches and its log actually contains `prevLogIndex` with `prevLogTerm`. On acceptance it walks the incoming entries: where an existing entry at the same index has a different term, it truncates its log at that point (this is how a stale leader's uncommitted entries get overwritten after a heal), then appends anything it does not already have. Entries it already holds with the same term are left alone, so re-delivery is harmless. It then raises its own `commitIndex` to `min(leaderCommit, log length)` and applies newly committed ops.

On rejection, the leader decrements that peer's `nextIndex` by one and retries at once. This is the simple version of the backtracking the paper describes: one index per round trip until the logs line up. It is slower than the conflict-term optimization in the paper for deeply diverged logs, but the logs here are short, the retry is immediate, and the simplicity makes the behavior easy to follow. This is a deliberate tradeoff, not an oversight.

### The commit rule

`tryAdvanceCommit()` is the most safety-critical function in the file, and it has one restriction that is easy to get wrong: the leader may only advance `commitIndex` to an entry from its own current term, once a majority (itself plus peers whose `matchIndex` reaches that index) holds it.

Entries from older terms become committed only indirectly, when a later entry from the current term commits on top of them. The reason is the scenario in Figure 8 of the Raft paper: an old-term entry replicated to a majority can still be overwritten by a future leader in some interleavings, so counting replicas of it directly is not safe. Counting replicas of a current-term entry is safe, because electing that leader required a majority with up-to-date logs.

The leader scans downward from the end of its log, takes the first (highest) index that satisfies the rule, and stops. Followers learn about the new commit index from the next AppendEntries, which is why a follower's commit and apply visibly lag the leader's by a heartbeat or two. The demo accounts for this explicitly: after its writes, it runs until all digests match instead of comparing immediately.

Applying is separate from committing. `applyCommitted()` walks from `lastApplied` up to `commitIndex` and queues each op; the cluster drains that queue after message delivery and feeds the ops to the node's KV store. A node never applies an entry it has not committed, and never applies one twice, because `lastApplied` only moves forward.

### Step-down

Two rules keep old leaders from lingering:

- Any message arriving with a term higher than `currentTerm` forces the node to adopt that term, become a follower, and clear its vote. This check runs at the top of `receive()`, before the message type is even looked at.
- An AppendEntries with a term equal to the node's own converts a candidate back to a follower: a leader for this term already exists, so the candidacy is over.

A partitioned leader hears neither of these, because no messages reach it. It stays leader on its side of the partition, in an old term, and keeps accepting client appends to its log. What it cannot do is commit them, because commits need replies from a majority. That asymmetry, append yes, commit no, is the core behavior the demo's phase 4 checks.

## The network simulator

`Network` is a message queue with rules, not a socket layer:

- Each send draws a latency between 1 and 5ms from the shared RNG and queues the message with a delivery time and a sequence number.
- A send is dropped silently (and counted in `dropped`) if the sender or receiver is in the crashed set, if a partition separates them, or if a random draw falls under `dropProb`.
- `step(now)` returns all due messages sorted by delivery time, then sequence number. The sort is what removes the last source of nondeterminism: without it, delivery order would depend on queue insertion details.

Partitions are exactly two sets of node ids. Traffic inside a set flows; traffic across sets is dropped. A node listed in neither set can talk to everyone, which none of the scenarios use, but it is how the code behaves.

`Cluster` exposes the drop rate as its `dropProb` option and hands it to `Network`. The default is 0, and because the drop draw already happened on every send, existing seeded scenarios are unchanged. Values outside 0..1 are rejected at construction.

## Determinism

Determinism is the design decision the rest of the project leans on, so it is worth being precise about where it comes from:

- There is one RNG per cluster, created from the seed with mulberry32, and it is shared by everything: node election timers, network latency, drop draws. Draws happen in a fixed order because stepping is single-threaded and node iteration follows the ids array.
- The clock only moves when `step()` is called, in fixed increments.
- Delivery order is fully sorted, as described above.

Given the same seed and the same sequence of cluster calls, the run is identical, down to the event log. The determinism tests prove exactly that: they run a scenario (election, writes, partition, heal) twice on seed 99 and compare the full JSON of the event list, and check that seed 100 produces a different one. The corollary is that changing the order of operations, or adding an RNG draw anywhere, changes every downstream result for that seed. Seeds are stable for this code, not across edits to it.

The event log deserves a mention of its own. `Cluster` watches role, term, and commit index for every node after each step and records transitions ("node 3 became leader (term 2)", "node 1 committed index 4"), plus explicit entries for writes, partitions, crashes, and restarts. Tests parse this log to check the one-leader-per-term invariant, the demo prints it as its timeline, and the dashboard renders it. It is capped only in the snapshot: `state()` returns the last 60 events, while the full list stays in memory.

## Client writes, end to end

A full write through `Cluster.clientWrite(key, value)` goes like this:

1. The cluster finds the current leader: among live nodes with role leader, the one with the highest term. During a partition there can be two leaders, and the highest-term one is the only one that can hold a majority, so it is the one a retrying client would eventually reach. Callers can also pass `nodeId` to target a specific node, which is how the demo writes to the isolated leader on purpose.
2. The target node's `clientWrite` checks its role. A non-leader returns `{ok: false, leaderHint}` without appending anything. A leader appends `{term, index, op}` to its log and returns the index.
3. The cluster then steps the clock in 10ms increments, watching the leader. Three outcomes:
   - The leader's `commitIndex` reaches the entry's index: success, `{ok: true, committed: true, index, leader}`.
   - The leader stops being leader mid-write (it saw a higher term): `{ok: false, reason: 'lost-leadership'}`.
   - 3000ms of virtual time pass with no commit: `{ok: false, reason: 'commit-timeout'}`. This is the partitioned leader's outcome. The entry stays in its log, uncommitted, until a heal lets a real leader's log overwrite it.

Meanwhile the AppendEntries flow from the previous section is what moves the entry to followers and their replies back, the leader commits, the next heartbeat carries `leaderCommit` out, and followers apply. By the time `clientWrite` returns success, the leader has applied the op; followers may still be a heartbeat behind, which is why the tests use a `settle()` helper that runs until all logs and digests agree before asserting on them.

Reads are much weaker than writes, and it is worth saying so: `Cluster.get(key)` returns the value from the first live node it checks, using that node's local KV store. It is a test and demo convenience for verifying convergence, not a linearizable read. A node that is behind, or an isolated stale leader, can return old values. It cannot return a value the cluster never committed, because a node only applies committed entries, but staleness is possible. There is no read-index or lease mechanism.

`clientDelete` follows the same path with a `delete` op. It is a near-copy of `clientWrite` with one difference: it does not check for lost leadership while waiting, only for commit or timeout. A delete aimed at a leader that steps down mid-wait reports `commit-timeout` rather than `lost-leadership`.

## Crash and restart

`Cluster.crash(id)` snapshots the node's persistent state, marks it not alive, and adds it to the network's crashed set, so sends to and from it drop. The node's KV store is left as it was but is never read while the node is dead, and `state()` reports the node as role `crashed`.

`restart(id)` builds a brand new `RaftNode`, restores the snapshot into it, and gives it a fresh, empty KV store. The rebuild then happens through the normal protocol, with no special recovery path: the node is a follower with `commitIndex` and `lastApplied` at 0, the leader's next AppendEntries carries a `leaderCommit`, the follower raises its commit index to match its log length, and `applyCommitted()` replays its whole log into the empty store in order. Its digest converges to the cluster's once it has also received any entries it missed while dead, which arrive through the usual `nextIndex` backtracking.

One dashboard-relevant detail: `Cluster.heal()` does two things, not one. It clears the partition, and it also restarts every crashed node. The dashboard's "heal network" button therefore doubles as the way to bring a crashed leader back. The event log records this as "partition healed (crashed nodes restarted)".

## The KV store and the digest

`KVStore` is a Map plus three small behaviors: `apply` handles `set` and `delete` and ignores anything else, `snapshot()` returns a plain object with sorted keys, and `digest()` returns an 8-character hex string.

The digest is FNV-1a, 32-bit, computed over lines of the form `key=json(value)`, sorted by key before hashing. Sorting is the important part: two nodes that applied the same ops hold the same entries, but Map insertion order could differ if ops arrived in different orders, and the digest must not depend on that. Equal digests mean equal contents for any practical purpose here; like any 32-bit hash, collisions are possible in principle, so tests that need certainty compare full log contents as JSON as well, and the strongest convergence checks do both.

## The demo

`bin/demo.mjs` runs seed 4242 through five phases and asserts as it goes:

1. Election: exactly one leader emerges.
2. Writes: `alpha`, `beta`, `gamma` commit through the leader; after a settle wait, all five digests match.
3. Partition: the leader is cut off alone against the other four. The majority side elects a new leader.
4. Writes during the partition: `delta` commits on the majority side. A write sent directly to the isolated leader times out and its commit index does not move. A write sent to a follower is rejected with a leader hint pointing at the new leader.
5. Heal: the old leader steps down, every node ends with identical log contents and identical digests, `alpha` and `delta` are still there, and the uncommitted `stale` key is gone.

It prints a timestamped timeline drawn from the event log, filters out the noisy per-index commit events, and exits 0 with `PASS: all assertions held` or 1 with a failure count. The whole thing takes seconds because the clock is virtual.

## The dashboard

`web/server.mjs` holds one cluster (seed 4242) and three routes:

- `GET /` serves `web/index.html`.
- `GET /api/state` returns `cluster.state()`: virtual time, current leader, partition flag, per-node role, term, log length, commit index, last applied, KV size and digest, and the last 60 events.
- `POST /api/control` takes `{action}` and supports `partition-leader`, `crash-leader`, `heal`, `write-random`, and `reset`.

The server steps the cluster 40 virtual ms every 100 real ms, and every 50 ticks (about 5 real seconds) it writes a random key on its own, provided the network is not partitioned and a leader exists, so the dashboard moves without input. Random write values come from a separate RNG seeded 777, independent of the cluster's RNG; the cluster's determinism story applies to scripted runs, not to the dashboard session, which also depends on when a human clicks. `reset` replaces the cluster with a fresh seed-4242 one and zeroes the write counter. The port is 4174 by default and can be set with the `PORT` environment variable.

The page itself is one self-contained HTML file. It polls `/api/state` every 500ms, colors leaders green, candidates amber, followers blue, crashed nodes grey, and highlights the event classes it recognizes (became leader, stepped down, faults) with simple regexes.

## Tests: what they establish, and what they do not

The suite has 20 tests in 7 groups, all on fixed seeds, all run through the virtual clock:

- Leader election (3 tests): exactly one leader is elected; a healthy leader is stable over 10 virtual seconds with no re-elections; and across a partition, a leader crash, and a heal, no term ever has two leaders. That last test parses the event log for "became leader" lines and checks the per-term invariant directly, and also asserts there is never more than one live leader while the network is whole. It allows two live leaders during a partition and briefly after a heal, because a stale leader cannot know it is stale until a higher-term message reaches it. The invariant Raft actually promises is one leader per term, and that is what the test enforces.
- Client writes (4 tests): a write commits and reaches every node; a write to a follower is refused with the right leader hint; five writes apply in write order on every node, checked against each node's log; a delete converges and the key is gone.
- Fault tolerance (4 tests): a minority leader's commit index stays frozen and its write times out; committed keys survive a leader crash and re-election, and writes continue; a crashed follower restarts and converges after missing four writes; after a heal, logs and digests are identical everywhere and an uncommitted minority write does not leak into state.
- Determinism (2 tests): the same seed run twice gives a byte-identical event sequence; a different seed gives a different one.
- Node-level safety (2 tests): a stale-term RequestVote does not disturb a sitting leader and gets no vote; a candidate with a shorter log cannot get a vote from a node holding an entry.
- KV digest (1 test): two stores whose entries flatten to the same text still get different digests.
- Random message drops (4 tests): at 30% loss the cluster still elects, commits, and converges with drops counted; at 100% loss nobody is elected and nothing is delivered; the same seed reproduces the same leader, drop count, and digests; a `dropProb` outside 0..1 is rejected.

The limits matter as much as the coverage:

- Seeds are fixed and few. Nothing runs randomized or fuzzed scenarios, sweeps seeds, or throws random fault schedules at the cluster. A bug that only appears on untested seeds or timings would not be caught.
- Everything runs in one process on the virtual clock. Message reordering beyond the latency model, duplicated delivery, slow or stuck nodes (as opposed to cleanly crashed ones), and real network behavior are out of scope.
- The checks are state comparisons (digests, log JSON, event parsing), not a model checker. There is no exhaustive exploration of interleavings.

In short: the tests establish that the implementation follows the protocol correctly on the scenarios it was designed around, reproducibly. They do not establish correctness in general, and no finite test suite for Raft does.

## Running it

Requires Node 18 or newer (developed and verified on Node 24). No dependencies, nothing to install.

```bash
# full verification: tests, then the scripted demo
bash demo.sh

# tests only (20 tests)
node --test tests/raft.test.mjs

# scripted fault-injection demo only
npm run demo

# live dashboard at http://localhost:4174
npm run dashboard
```

One quirk to know: the `test` script in `package.json` is `node --test tests/`, passing the directory. Current Node versions treat that as a module path and fail with `MODULE_NOT_FOUND` instead of discovering the test file. `demo.sh` and the direct command above pass the file path and work. Use those.

## Extending it

The seams are where the files meet:

- A new operation type: add a branch in `KVStore.apply` and a client method on `Cluster` modeled on `clientDelete`. Ops are plain objects carried through the log untouched by `raft.mjs`, so no consensus changes are needed. The digest picks up new ops automatically as long as values stay JSON-serializable.
- A different state machine: anything with `apply(op)`, `get`, `size`, and `digest` can replace `KVStore` in `Cluster`'s node records. Raft only guarantees the ops arrive in the same order everywhere; what they mean is the state machine's business.
- Cluster size and ids: `new Cluster({n, seed, ids})` already parameterizes both. The demo, tests, and dashboard all fix `n` at 5, but nothing in `src/` assumes five nodes. Even sizes work mechanically and are a good way to see why odd sizes are preferred: a 2-2 split in a 4-node cluster can elect nobody.
- Tuning message loss: `new Cluster({ dropProb: 0.3 })` drops 30% of sends, drawn from the shared RNG, so lossy runs are still reproducible from the seed. The dashboard does not expose a control for it yet.
- A real transport: `RaftNode` is already transport-free. A networked version would keep `raft.mjs` as is, replace `Network` with sockets, and drive `tick(now)` from a real timer, calling `receive` as messages arrive and sending whatever both return. The hard parts of that project are the ones this one simulates away: durable storage for the persistent state (currently an in-memory snapshot), and message duplication and reordering on real networks.

## Known limitations

Stated plainly:

- No disk persistence. Persistent state is an in-memory snapshot taken at crash time. Kill the process and everything is gone.
- No membership changes. The peer set is fixed at construction; nodes cannot join or leave, and there is no joint consensus.
- No log compaction or snapshotting. Logs grow forever. Fine for demos and tests, unusable for long-lived state.
- Reads are not linearizable. `Cluster.get` reads one node's local store and can return stale values.
- `nextIndex` backtracking moves one index per failed round trip. Correct, but slow to realign a follower whose log diverged a long way back.
- Partitions are a single split into two sets. No asymmetric or partial-mesh fault shapes.
- One process, one thread, virtual time. It models Raft's logic, not its deployment.
