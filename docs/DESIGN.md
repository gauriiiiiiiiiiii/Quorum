# Quorum: design

*A replicated key-value store where every failure can be replayed from one seed.*

Status: everything described here is built and tested. Decisions marked
**(call)** were made by the designer, not stated in the build prompt, and are
open to change. Everything else comes from the build prompt. New to the project?
Read [PROJECT-EXPLAINED.md](PROJECT-EXPLAINED.md) first.

---

## 1. Intent

Quorum is a portfolio project for backend and distributed-systems roles. It has
two halves:

1. A key-value store (`GET`, `PUT`, `DELETE`, `CAS`) replicated across 3 or 5
   nodes with Raft, written from the paper, not from an existing library.
2. A deterministic simulator that runs the whole cluster in one process and
   owns time, network, disk, scheduling and randomness. It injects faults,
   checks correctness after every step, and replays any failure from a seed.

The author must be able to explain and defend every line in an interview. That
shapes the design more than performance does: small files, one idea per
function, and every non-obvious decision written down with its alternatives.

## 2. Goals, non-goals, anti-goals

**Goals**

- Raft per Figure 2 of the paper: elections, replication, the current-term
  commit rule, snapshots, plus ReadIndex and client sessions.
- One seed fully determines a run. Same seed, same trace hash, every time.
- The simulator finds each of eight planted bugs within a bounded number of
  seeds, and shrinks a failing run to a short readable trace.
- The same Raft, KV, driver and WAL code runs in simulation and in real mode.
  Only the transport and the file implementation differ.
- A learning note and five interview questions per milestone.

**Non-goals (v1)**

Membership changes, multi-Raft sharding, cross-key transactions, TLS and
logins, a web UI, PreVote, leader leases. The project can be deployed with
Docker or as a plain process (see [OPERATIONS.md](OPERATIONS.md)), but it is not
meant to hold data that matters.

**Anti-goals** (the project fails if these happen, even if tests pass)

- Code copied or closely paraphrased from hashicorp/raft, etcd-io/raft or
  similar.
- A simulator that tests code real mode does not run.
- Reported numbers (benchmarks, seeds-to-catch, shrink ratios) that were not
  actually measured.
- A run that cannot be replayed from its seed.

## 3. Constraints

- Go 1.25, standard library first. This is the version installed on the
  development machine, so it is also what the Docker image and CI use.
- Module path `github.com/gauriiiiiiiiiiii/quorum`, matching the GitHub repository.
- Dependencies: `porcupine` (linearizability), `cobra` (CLI), `grpc` and
  `protobuf` (messages between real nodes). gRPC is pinned to v1.84.1, because
  v1.86 needs Go 1.26.
- In `internal/raft`, `internal/kv`, `internal/driver`, `internal/wal`,
  `internal/sim`, `internal/workload`, `internal/check`, `internal/shrink`: no
  goroutines, no real clock, no global `math/rand`, no map iteration where order
  can reach an output. `test/purity_test.go` enforces all but the last.

## 4. Approaches considered

**A. Pure state machine + `Ready` + shared driver + explicit fault plan
(chosen).** The Raft node is a value with three inputs and one output struct.
A small driver turns that output into storage writes, sends and KV applies.
The simulator is a single-threaded event loop that calls drivers one event at
a time. Deterministic by construction, and the driver is the same code in real
mode. Cost: the code is callback-and-queue shaped, which reads less naturally
than blocking code.

**B. Goroutine per node with mocked clock and network** (the MIT 6.824 lab
style). Reads naturally, but the Go scheduler decides interleavings, so a run
is not reproducible from a seed. Replay and shrinking, the point of the
project, would not work. Rejected.

**C. Wrap an existing Raft library in the simulator.** Fastest to a working
store, but breaks the "from the paper" rule and teaches the simulator, not
Raft. Kept only as a stretch goal (wrap etcd-io/raft to compare).

Within A, one sub-choice matters and is hard to change later: **faults are an
explicit schedule generated up front from the seed**, not decisions made
inline while the run executes. See 7.3.

## 5. Architecture

```
Seed ──> Plan generator ──> Plan (fault windows, crash/restart times, client op lists)
                              │
Seed ──> Simulator core (event queue, virtual clock, random choices)
                              │ next event
                              ▼
Sim clients ──> Driver ──> Raft node        Driver <──> Sim network
     │            │   └──> KV store         Driver <──> WAL ──> Sim disk
     │ ops        │ status after every step
     ▼            ▼
  History ──> Checkers ──on failure──> Trace replay + shrinker
```

### 5.1 Packages

| Package | Role | Shared sim/real |
|---|---|---|
| `internal/raft` | Pure Raft state machine. No I/O. | yes |
| `internal/kv` | KV state machine, client dedup table, snapshot encode/decode. | yes |
| `internal/driver` | Glue: feeds inputs to the node, persists, sends, applies. **(call)** | yes |
| `internal/wal` | What the files contain: records with CRC32-C, replay, recovery. **(call)** | yes |
| `internal/codec` | Small binary encoder and decoder for commands, records and snapshots. | yes |
| `internal/env` | Interfaces: `Rand`, `Disk`, `Buggify`. | yes |
| `internal/sim` | Event loop, virtual clock, random choices, sim network, sim disk, plan, trace. | sim only |
| `internal/workload` | Client logic: find the leader, retry safely. | yes |
| `internal/check` | Invariants, Porcupine model, liveness. | checker reused by real-mode chaos test |
| `internal/shrink` | Plan minimizer. | sim only |
| `internal/sweep` | Runs many simulations in parallel, one goroutine each. **(call)** | sim only |
| `internal/real` | gRPC transport, files, HTTP API and client. Besides `sweep`, the only goroutines. | real only |
| `internal/bugs` | `Flags` struct for planted bugs, all false by default. | yes |
| `cmd/quorum` | CLI: `sim`, `sweep`, `shrink`, `node`, `bench`. | |

`internal/driver`, `internal/wal` and `internal/sweep` are not in the build
prompt's suggested layout. `sweep` keeps goroutines out of `internal/sim` and is
shared by the CLI and the tests. The other two exist so that "persist before send" and "detect a torn record"
are tested by the simulator and then run unchanged in real mode. Without them,
that logic would live once in `internal/sim` and again in `internal/real`, and
the simulator would be testing a copy.

## 6. Raft node

### 6.1 API

```go
func New(cfg Config, st State) *Node                      // st is what was on disk
func (n *Node) Tick() Ready                               // one unit of logical time
func (n *Node) Step(m Message) Ready                      // a message from a peer
func (n *Node) Propose(commands ...[]byte) (uint64, Ready) // client writes (leader only)
func (n *Node) ReadIndex(ids ...uint64) (bool, Ready)     // client reads (leader only)
func (n *Node) Compact(index uint64, data []byte, keep uint64) // a snapshot was taken
func (n *Node) State() State                              // everything that belongs on disk
func (n *Node) Status() Status                            // view for checkers and operators

type Ready struct {
    HardState  *HardState  // these three must be durable before anything below happens
    Entries    []Entry     // an entry with a known index replaces it and all later ones
    Snapshot   *Snapshot
    Messages   []Message
    Committed  []Entry     // to apply, in order
    ReadStates []ReadState // reads that are safe once their index has been applied
}
```

Every input returns the `Ready` caused by that input. There is no separate
`HasReady`/`Advance` handshake **(call)**: the driver does not feed the node new
input until the previous `Ready` is fully handled. `Ready.Merge` joins the
outputs of several inputs, so that they share one disk sync.

`Message` is one flat struct with a `Type` field. The types are named after the
paper's RPCs. A heartbeat is an `AppendEntries` with no entries. `internal/real`
translates messages to protobuf, so Raft does not know about the wire format. A
test fills every field by reflection and checks that nothing gets lost.

### 6.2 Rules that are easy to get wrong

- **Term change resets the vote, nothing else does.** `votedFor` is cleared
  only when `currentTerm` increases.
- **Up-to-date check** when granting a vote: compare last log term, then last
  log index.
- **Commit rule:** the leader advances `commitIndex` to N only if a majority
  has `matchIndex >= N` **and** `log[N].term == currentTerm` (paper 5.4.2,
  Figure 8).
- **No-op on election (call).** A new leader appends an empty entry in its own
  term. Without it, old-term entries can sit uncommitted forever under an idle
  workload, and ReadIndex is unsafe because the leader does not yet know the
  true commit index (Raft thesis 6.4). The build prompt does not mention this;
  it is required for linearizable reads.
- **All index arithmetic lives in `log.go` (call).** The log has a base index,
  because old entries are dropped after a snapshot.
- **ReadIndex acks must belong to the read.** The heartbeat round that
  confirms leadership carries a round number; acks from an earlier round do
  not count.
- **The commit index a follower takes over** is limited to the entries that the
  message itself covers (Figure 2, AppendEntries step 5).
- **Truncate only at a real conflict.** A delayed old message must not remove
  newer entries.
- **A leader without a majority steps down** after an election timeout without
  answers (thesis 6.2) **(call)**. Safety does not need it, but clients that wait
  at a cut-off leader are told to go elsewhere.

- **A refusal may point before the match.** It names the start of the follower's
  whole conflicting term. The leader resumes after the last entry known to match,
  and judges whether an answer is old by the entry it refuses, not by this hint.
- **Snapshots travel in chunks** (Figure 13), 256 KiB each, one at a time. In one
  piece, a large one holds up the heartbeats behind it until the follower stands
  for election. Heartbeats continue between the chunks.

Two optimizations from the paper and thesis are included, because without them
recovery is painfully slow: a refused `AppendEntries` says where to resume (end
of 5.3), and the leader sends new entries without waiting for earlier answers.

### 6.3 Driver

The driver owns one node, one KV store and the files. It is a resumable state
machine and never blocks:

```
Handle(inputs...):
    if syncing: queue inputs (drop ticks); return
    ready = all ticks and messages in order
            + one Propose for all writes + one ReadIndex for all reads
    if ready has HardState, Entries or Snapshot:
        write them; start a sync; hold ready
    else:
        finish(ready)

SyncDone():                    // called by the environment
    finish(held ready)
    Handle(queued inputs...)   // one batch: group commit

finish(ready):
    send messages; load a received snapshot
    apply committed entries; answer their clients
    answer reads whose index has been applied
    answer requests that lost their leader
    maybe take a snapshot
```

In real mode `SyncDone` is called right after `f.Sync()` returns. In the
simulator it is called from a scheduled event, which is how slow disks are
modelled. **(call)** A node handles nothing while its sync is pending, exactly
as a blocking loop would behave. The alternative, letting the leader sync in
parallel with its followers (thesis 10.2.1), would save about one sync per write
and needs more bookkeeping. It is in [IDEAS.md](IDEAS.md).

The leader counts itself in the majority as soon as it appends. That is safe
here because its `AppendEntries` messages, and therefore every reply, are
released only after its own write is durable.

On every start the driver rewrites the log file before anything else. That
removes a torn record, and makes sure that what was read is on the disk and not
only in the operating system's cache. Without it, a node could act on data that
a second crash then removes.

## 7. Simulator

### 7.1 Event loop

Virtual time is an `int64` count of microseconds. The loop pops the smallest
`(time, seq)` from a `container/heap`, where `seq` is a counter assigned when
the event is scheduled. That pair is a total order, so there are no ties to
break by chance.

Event kinds: node tick, message, client request, reply, client timers, fault
start and end, crash, restart, sync done. Each node has a boot number that
increases on every start; ticks and syncs of an earlier boot are discarded.

After every event the loop (1) appends the event and the touched node's
status to the trace, (2) runs the incremental checkers. A failed check stops
the run and reports seed, time and event number.

### 7.2 Randomness

One `uint64` seed. Plans are generated from ordinary streams, derived from the
seed and a name, so that a new stream does not change what old ones produce.

Choices made *during* a run use `dice` instead **(call)**. Each choice depends
on the seed, the component (such as `net/n1>n2`) and the current virtual time,
but not on how many choices came before. With ordinary streams, removing one
message shifted the luck of every later message on that link, and the shrinker
could hardly remove anything.

### 7.3 The plan

Before the loop starts, `GeneratePlan(seed, nodes)` produces plain data: the
cluster size, delay and sync times, snapshot settings, the faults with their
start and end, and each client's operations with their start times. Chaos lasts
10 s, then 10 s are calm.

Faults: partition, drop, duplicate, delay-spike, slow-disk, crash,
crash-on-sync, leader-churn. A crash hits a fixed node or whoever leads at that
moment, because the plan cannot know who that will be. Crash-on-sync and
leader-churn were added when measurements showed that planted bugs 1 and 2 were
hard to reach. They are general faults in every seed's mix, not scripts for
those bugs.

`Run(seed, plan)` executes a plan. The shrinker edits it: it deletes a fault or
a client operation and runs again. Removing an item can still change which
messages are sent, so a shrunk run is not a strict part of the original; the
shrinker only requires that the same check still fails.

### 7.4 Network and disk

**Network.** A send becomes zero, one or two deliver events at
`now + delay`. Delay is a base range with occasional long spikes; unequal
delays give reordering for free. A partition is checked at delivery time, so
messages in flight when it starts are lost. Client-to-node links are faulted
independently of node-to-node partitions: a client must be able to reach a
leader that has been cut off from its peers, or the stale-read bug (planted
bug 6) can never show.

**Disk.** `env.Disk` has four calls: `Read`, `Append`, `Replace` (atomic) and
`Sync`. The simulated disk keeps synced contents and a list of pending writes.
On a crash, some number of the pending writes had been carried out. Replaced
files among them are complete. Appended bytes are lost, or, with torn writes on,
a random part from the front is kept. The shared `wal` package frames each
record as `length | crc32c | payload` and stops replay at the first record that
is short or fails its checksum.

`env.Disk` has no error results **(call)**. A node that cannot trust its disk
must not take part, so the real implementation stops the process on any write
error. Trying an `fsync` again after a failure is not safe.

The model assumes an honest disk: synced bytes are never lost or corrupted.
Raft itself assumes this; it is listed under limitations.

### 7.5 Buggify

Three places in shared code ask an injected `Buggify` whether to take a legal
but unusual path: `short-election-timeout`, `delay-apply` and `early-snapshot`.
It is passed in through the config, because a global would be shared by parallel
simulations. In real mode the answer is always no. In simulation each site on
each node is off, or fires 2, 5 or 10 percent of the time during the chaos
phase.

## 8. Clients, history, checkers

### 8.1 Clients and sessions

Each client has an ID and runs its operation list closed-loop: one operation
outstanding at a time. A write carries `(clientID, seq)`. On timeout or a
"not leader" reply the client retries **the same seq** on another node, and
keeps retrying until it gets an answer. The KV store keeps, per client, the
last applied seq and its result; a command with a seq it has already applied
returns the saved result without applying again. This table is part of the
snapshot.

Reads go through ReadIndex and do not enter the log.

### 8.2 History

The recorder stores one record per operation: invoke time, return time, input,
output. A retry does not create a new record. An operation still unanswered
when the run ends is recorded as returning at infinity with unknown output,
which tells Porcupine it may or may not have happened.

Each client has one operation open at a time. This bounds concurrency at the
number of clients (3 to 5), which keeps the linearizability search fast.

### 8.3 Checkers

After every step, incremental so cost is proportional to what changed. Checks
use facts that left the node or are durable. In-memory state alone can
legally roll back: a node that crashes before its fsync may restart with a
lower term and vote again, because the first vote was never sent.

| Check | Paper property | How |
|---|---|---|
| `one-leader-per-term` | Election Safety | `term -> leader` map |
| `one-vote-per-term` | (Figure 2, RequestVote) | `(node, term) -> candidate` from sent messages, kept across restarts; standing for election counts as a vote for oneself |
| `term-never-decreases` | | last term seen per node |
| `log-matching` | Log Matching | `(index, term) -> fingerprint`, where a fingerprint covers the entry and all before it |
| `leader-completeness` | Leader Completeness | a new leader's fingerprint at the last index committed in an earlier term |
| `committed-never-changes` | | commit index never goes back within a boot; every node's fingerprint at its commit index agrees |
| `state-machine-safety` | State Machine Safety | `index -> entry` once applied; nothing uncommitted is applied |
| `same-state` | | `index -> hash of the store`, sessions included |

At the end of a run: Porcupine over the history, partitioned per key, with a
model of `absent | value` and operations get, put, delete, cas. Porcupine's
wall-clock timeout is the one place real time touches a verdict; a timeout is
reported as `linearizability-undecided`, and history size is bounded so it
should not happen. It has not happened so far.

Liveness: within 8 s of the start of the calm phase all nodes must agree on a
leader and keep it (`stable-leader`), and every client operation must be answered
within 8 s (`client-progress`). At the end of the run every node must know at
least the entries that were committed by then (`catch-up`).

**The checkers had bugs too.** Twice a correct run was reported as a failure:
in 72 of 10,000 seeds, because a snapshot and the entries after it were looked
at in the wrong order, and in seed 6072, because a commit was followed by a
snapshot and a crash before the checker noticed it. Both are unit tests now.

### 8.4 Determinism test

A test runs 1,000 seeds twice in the same process and compares the SHA-256 of
the full traces. A second test parses the deterministic packages and fails on `go`
and `select` statements, on imports of `time`, `sync`, `os` and `net`, and on
package-level `math/rand/v2` functions.

## 9. Planted bugs

`bugs.Flags` is a struct passed in through config, not a set of globals
**(call)**, so parallel sweeps in one process can run different bugs.

| # | Bug | Lives in | Caught by | Needs |
|---|---|---|---|---|
| 1 | Vote sent before the term and vote are durable | driver | one-vote-per-term | crash during a sync |
| 2 | Commit an old-term entry by counting replicas | raft | Leader Completeness | Figure 8: leader crashes and small `AppendEntries` |
| 3 | Skip the `prevLogTerm` check | raft | Log Matching | divergent logs |
| 4 | Apply entries before they are committed | raft/driver | State Machine Safety | leader change with uncommitted tail |
| 5 | Dedup table left out of the snapshot | kv | same-state | snapshot + restart |
| 6 | Leader answers reads locally | raft/driver | Porcupine | partitioned leader reachable by a client |
| 7 | Don't truncate a conflicting follower log | raft | several checks; the test requires Leader Completeness | divergent logs |
| 8 | Clear `votedFor` on entering follower state in the same term | raft | one-vote-per-term | two candidates and a delayed `RequestVote` |

Bug 8 as worded in the build prompt ("reset `votedFor` incorrectly on term
change") is ambiguous. *Failing* to clear the vote on a new term only hurts
liveness. The safety bug is clearing it when the term did **not** change, so
that is the one planted **(call)**.

Bug 2 is the hardest to hit: it needs the Figure 8 interleaving. Two things
make it reachable. First, followers must be able to acknowledge an old-term
entry without also acknowledging the new leader's no-op. If one
`AppendEntries` always carried the whole tail, both would be acknowledged
together and the broken commit rule would behave like the correct one. Hence
the cap on entries per message. Second, the plan can crash whoever leads at a
given moment.

**What counts as "caught" (call).** A planted bug must fail the named check
within 1,000 seeds of the ordinary plan generator, at default settings. Tuning
the generator for every seed is allowed. A scenario or configuration written
for one bug is not. If a bug needs more seeds, the real number is reported and
discussed, not hidden. The measured numbers are in
[BENCHMARKS.md](BENCHMARKS.md). Bug 2 is the rarest, with 2 of the first 1,000
seeds.

## 10. Replay and shrinking

`quorum sim --seed N --trace` prints one line per event: virtual time, node,
event, and what changed (role, term, vote, leader, last index, commit).
`--steps N` stops after N events.

`quorum shrink` first tries to turn off torn writes and buggify. For
linearizability, which is judged only at the end, it also looks for the earliest
end of the run that still fails. Then it removes chunks of faults and
operations, large ones first, and finally single items, as long as the same
check still fails. `--out` saves the result, and `quorum sim --replay` runs it.

## 11. Real mode

One goroutine per process owns the driver and reads inputs from a channel:
ticks from a ticker, messages from the transport's receive goroutines, client
requests from HTTP handlers. It takes everything that is waiting as one batch.

Nodes talk over gRPC, with one stream per peer and direction **(call)**. Raft
does not need a reply to belong to a request, and tolerates loss, so a full
queue drops messages instead of blocking the loop.

HTTP API: `GET`, `PUT` and `DELETE` on `/kv/{key}`, `POST /cas/{key}`,
`/status` and `/healthz`, with client ID and sequence number as headers. A node
that does not lead answers 421 and names the leader. 503 and 504 mean that the
outcome is unknown.

`docker-compose.yml` runs five nodes. `docker-compose.chaos.yml` adds Toxiproxy
with one proxy per directed link. The chaos test disturbs links and containers
under load, records a history, and checks it with the same Porcupine model. It
was tested with planted bugs too. The first version did not catch `local-reads`;
note 03 tells what was missing.

## 12. Known limitations

- **Honest disks.** Data that was synced is assumed to stay intact. Damage in
  the middle of the log is detected by its checksum, but looks the same as a
  write cut short by a crash, so everything after it is dropped. A damaged
  snapshot stops the node from starting.
- **Fixed members.** A node that lost its disk cannot come back.
- **No TLS and no login.** Run it only on a private network.
- **No PreVote.** A node that returns from a partition can force one needless
  election.
- **Everything in memory.** The store must fit into memory, and a snapshot
  writes all of it while the node waits. From about 50 MB on, that can take
  longer than the default election timeout.
- **Sessions are never removed.** Each client ID that ever wrote costs a little
  memory for ever.
- **One sync at a time.** A write takes a sync on the leader and then one on a
  follower.
- **The simulator tests a model** of the network and disk, not the kernel, gRPC
  or HTTP. The Docker chaos test covers those, in far fewer situations.
- **All simulated clocks run at the same speed.** Safety does not depend on
  clocks, but election timing with uneven clocks is untested.

## 13. Decision log

Append one line per decision as milestones land: date, decision, why,
alternative rejected.

| Date | Decision | Why | Rejected |
|---|---|---|---|
| 2026-12-15 | Pure node + `Ready`, single-threaded sim | Only approach that replays from a seed | Goroutine per node |
| 2026-12-15 | Faults as an up-front plan | Shrinker needs something to delete | Inline random faults |
| 2026-12-15 | Shared `driver` and `wal` packages | Sim must test the code real mode runs | Separate sim and real glue |
| 2026-12-15 | Driver blocks the node during fsync | Matches a simple real loop; no `Advance` | etcd-style async Ready |
| 2026-12-15 | No-op entry on election | Needed for ReadIndex and idle commit | None viable |
| 2026-12-15 | Log base index from milestone 2 | Avoid index retrofit at snapshots | Add offset in milestone 5 |
| 2026-12-15 | Plan streams derived by name | Adding a stream keeps old plans stable | Sequential splitting |
| 2026-12-15 | Message types named after the paper's RPCs | Easier to follow next to Figure 2 | etcd-style short names |
| 2026-12-15 | Check votes from sent messages, not `Status` | No false alarms once crashes exist | Read `votedFor` after each step |
| 2026-12-15 | Cap entries per `AppendEntries` | Without it bug 2 cannot be observed | Send the whole tail |
| 2026-12-15 | Crash target may be "current leader" | Plan is fixed before anyone leads | Fixed node IDs only |
| 2026-12-15 | Planted bugs must be caught within 1,000 ordinary seeds | Makes "bounded" testable | A custom setup per bug |
| 2026-12-15 | Random choices keyed by virtual time (`dice`) | Shrinking hardly worked with streams | One stream per link |
| 2026-12-15 | Client operations have absolute start times | Removing one must not move the others | Pause after the previous one |
| 2026-12-15 | Group commit: inputs that arrive during a sync form one batch | Many writes share one slow sync | One sync per input |
| 2026-12-15 | Fast log back-up | One round trip per entry is too slow after an absence | Step back one entry at a time |
| 2026-12-15 | Keep some entries after a snapshot | Slightly slow followers need no snapshot | Drop everything |
| 2026-12-15 | Rewrite the log at every start | Removes torn records; data read is surely durable | Truncate the tail in place |
| 2026-12-15 | `env.Disk` without errors; stop on write errors | Retrying `fsync` is unsafe | Return errors to the driver |
| 2026-12-15 | Faults crash-on-sync and leader-churn | Bugs 1 and 2 were rarely reached | Scripts per bug |
| 2026-12-15 | Leader steps down without a majority | Clients at a cut-off leader waited for their timeout | Rely on client timeouts |
| 2026-12-15 | gRPC streams between nodes | Flow control and keepalive for free; well known | Own framing over TCP |
| 2026-12-15 | Client logic shared by simulator and HTTP client | Retry rules are easy to get wrong, so test them in the simulator | Two clients |
| 2026-12-15 | Toxiproxy with one proxy per direction | Links can fail one way only | One proxy per node |
| 2026-12-15 | Chaos test has roaming clients and frozen leaders | Without them it missed the planted stale-read bug | Loyal clients only |
| 2026-12-16 | Snapshots in chunks, inside `raft` | A 10 MB snapshot over 100 Mbit/s never arrived; in `raft` the simulator tests it | Split messages in the transport |
| 2026-12-16 | Check `catch-up` | A follower could stay behind for ever and no check noticed | Only `stable-leader` and `client-progress` |
| 2026-12-16 | Chunk size from a plan stream of its own | Splits small simulated snapshots, and leaves the rest of each plan as it was | A fixed size |
