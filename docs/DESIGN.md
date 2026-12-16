# Quorum: design

*A replicated key-value store where every failure can be replayed from one seed.*

Status: milestone 1 is built; the rest is design. Decisions marked
**(call)** were made by the designer, not stated in the build prompt, and are
open to change. Everything else comes from the build prompt.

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

Membership changes, multi-Raft sharding, cross-key transactions, TLS,
production deployment, a web UI, PreVote, leader leases, CheckQuorum.

**Anti-goals** (the project fails if these happen, even if tests pass)

- Code copied or closely paraphrased from hashicorp/raft, etcd-io/raft or
  similar.
- A simulator that tests code real mode does not run.
- Reported numbers (benchmarks, seeds-to-catch, shrink ratios) that were not
  actually measured.
- A run that cannot be replayed from its seed.

## 3. Constraints

- Go, standard library first. Installed toolchain: Go 1.25.14 **(call:** set
  `go 1.25` in `go.mod`; upgrade later if wanted**)**.
- Module path `github.com/gauriiiiiiiiiiii/quorum` **(call:** username taken from the
  local `gh`/git config; confirm**)**.
- Allowed dependencies: `porcupine` (linearizability), `cobra` (CLI), and the
  real-mode transport library chosen in milestone 6.
- In `internal/raft`, `internal/kv`, `internal/driver`, `internal/wal`,
  `internal/sim`, `internal/workload`, `internal/check`: no goroutines, no
  `time.Now`, no `time.Sleep`, no global `math/rand`, no map iteration where
  order can reach an output.
- One milestone at a time, plan first, stop for review after each.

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
Seed ──> Simulator core (event queue, virtual clock, named RNG streams)
                              │ next event
                              ▼
Sim clients ──> Driver ──> Raft node        Driver <──> Sim network
     │            │   └──> KV store         Driver <──> WAL ──> Sim file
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
| `internal/wal` | Record framing with CRC32, replay, torn-tail repair, over `env.File`. **(call)** | yes |
| `internal/env` | Interfaces: `Rand`, `Transport`, `File`/`Disk`, `Clock`. | yes |
| `internal/sim` | Event loop, virtual clock, RNG streams, sim network, sim disk, plan. | sim only |
| `internal/workload` | Simulated clients, history recorder. | sim only |
| `internal/check` | Invariants, Porcupine model, liveness. | checker reused by real-mode chaos test |
| `internal/shrink` | Plan minimizer. | sim only |
| `internal/sweep` | Runs many simulations in parallel, one goroutine each. **(call)** | sim only |
| `internal/real` | Network transport, `os.File` disk, HTTP API, the only goroutines. | real only |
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
type NodeID uint64 // 1..N, 0 means "none"

type Node struct{ /* unexported */ }

func New(cfg Config, restored Restored) *Node
func (n *Node) Tick() Ready                 // one unit of logical time
func (n *Node) Step(m Message) Ready        // a message from a peer
func (n *Node) Propose(data []byte) Ready   // a client command (leader only)
func (n *Node) ReadIndex(reqID uint64) Ready // milestone 3
func (n *Node) Status() Status              // read-only view for checkers and traces

type Config struct {
    ID             NodeID
    Peers          []NodeID   // all members, sorted, including ID
    ElectionTicks  int        // timeout drawn from [ElectionTicks, 2*ElectionTicks)
    HeartbeatTicks int
    Rand           env.Rand   // only source of randomness
    Bugs           bugs.Flags
}

type HardState struct {
    Term     uint64
    VotedFor NodeID
}

type Ready struct {
    HardState  *HardState  // non-nil if changed; durable before Messages leave
    Entries    []Entry     // to persist; Entries[0].Index <= last index means "truncate from there, then append"
    Messages   []Message   // send only after HardState and Entries are durable
    Committed  []Entry     // apply to the KV store, in order
    ReadStates []ReadState // milestone 3: reads now safe at a given index
    Snapshot   *Snapshot   // milestone 5: install this snapshot
}
```

Every input returns the `Ready` caused by that input. There is no separate
`HasReady`/`Advance` handshake **(call)**: the driver does not feed the node a
new input until the previous `Ready` is fully handled (see 6.3), so the node
never has two outstanding.

`Message` is one flat struct with a `Type` field. The types are named after the
paper's RPCs: `RequestVote`, `RequestVoteReply`, `AppendEntries`,
`AppendEntriesReply`, later `InstallSnapshot` and its reply. A heartbeat is an
`AppendEntries` with no entries. One `AppendEntries` carries at most
`MaxEntriesPerMessage` entries; planted bug 2 depends on that (section 9). Messages are plain Go structs; the wire encoding
lives in `internal/real` and can change without touching Raft.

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
- **Log has a base index from the start (call).** The log type stores
  `(baseIndex, baseTerm, entries)` from milestone 2, even though compaction
  arrives in milestone 5. Retrofitting an offset into index arithmetic is the
  classic source of off-by-one bugs.
- **ReadIndex acks must belong to the read.** The heartbeat round that
  confirms leadership carries a round number; acks from an earlier round do
  not count.

### 6.3 Driver

The driver owns one node, one KV store and one WAL. It is a resumable state
machine, never blocking:

```
Handle(input):
    if persisting: queue input; return
    ready = node.Tick() | node.Step(m) | node.Propose(cmd) | ...
    if ready has HardState or Entries:
        wal.Append(...); file.Sync()      // completion reported later
        persisting = true; hold ready
    else:
        finish(ready)

SyncDone():                                // called by the environment
    persisting = false
    finish(held ready)
    drain queued inputs in arrival order

finish(ready):
    transport.Send(ready.Messages)
    apply ready.Committed to KV; answer waiting clients
    serve ready.ReadStates once applied index has caught up
```

In real mode `SyncDone` is called right after `f.Sync()` returns. In the
simulator it is called from a scheduled event, which is how slow fsync is
modelled. **(call)** A node handles nothing else while its fsync is pending,
exactly as a blocking real-mode loop would behave. The alternative, letting
the node keep processing while writes are in flight, needs the
`Ready`/`Advance` bookkeeping etcd uses and buys throughput this project does
not need.

The leader counts itself in the majority as soon as it appends. That is safe
here because its `AppendEntries` messages, and therefore every reply, are released
only after its own write is durable.

## 7. Simulator

### 7.1 Event loop

Virtual time is an `int64` count of microseconds. The loop pops the smallest
`(time, seq)` from a `container/heap`, where `seq` is a counter assigned when
the event is scheduled. That pair is a total order, so there are no ties to
break by chance.

Event kinds: node tick, deliver message, client invoke, client timeout, fault
start, fault end, crash, restart, fsync done. Each node has an incarnation
number that increases on crash; events addressed to an old incarnation are
discarded.

After every event the loop (1) appends the event and the touched node's
status to the trace, (2) runs the incremental checkers. A failed check stops
the run and reports seed, time and event number.

### 7.2 Randomness

One `uint64` seed. Each component gets its own stream, derived by **name**:

```go
func Stream(seed uint64, name string) *rand.Rand {
    return rand.New(rand.NewPCG(seed, fnv64a(name)))
}
```

Streams: `plan`, `net/1>2` (one per directed link), `node/3/timeout`,
`node/3/phase` (when its first tick falls), `disk/2`, `client/4`, `buggify`. Deriving by name rather than by order means
adding a stream in a later milestone does not change what existing streams
produce, so old failing seeds keep failing the same way.

### 7.3 The plan

Before the loop starts, `GeneratePlan(seed, cfg)` produces a plain data
structure:

- fault windows: `{kind, from, until, params}` for partition (two groups),
  per-link drop rate, duplicate rate, delay spike, slow fsync;
- crash and restart times, with a flag for tearing the last write. The target is
  either a fixed node or "whoever leads at that moment", looked up when the event
  fires. The plan cannot know in advance who will lead, and Figure 8 needs
  leaders to crash;
- per-client operation lists: `{kind, key, value, thinkTime}`;
- the chaos/calm boundary.

`Run(seed, plan)` executes it. Per-message choices inside a window (is this
message dropped, how long is it delayed) come from the link's stream during
the run. Each message draws the same number of values whether or not a fault is
active, so removing a fault does not shift later draws on that link.

The plan is what the shrinker edits: it deletes a window, a crash or a client
op and reruns. Because fault rates per seed are drawn when the plan is
generated, different seeds stress different things. Removing an item can still
change which messages are sent, so a shrunk run is not a strict sub-run of
the original; the shrinker only requires that the same check still fails.

### 7.4 Network and disk

**Network.** A send becomes zero, one or two deliver events at
`now + delay`. Delay is a base range with occasional long spikes; unequal
delays give reordering for free. A partition is checked at delivery time, so
messages in flight when it starts are lost. Client-to-node links are faulted
independently of node-to-node partitions: a client must be able to reach a
leader that has been cut off from its peers, or the stale-read bug (planted
bug 6) can never show.

**Disk.** `env.File` is byte-level: `Append`, `Sync`, `ReadAll`, `Truncate`,
plus named files and atomic rename for snapshots. The sim file keeps a synced
prefix and an unsynced tail. A crash drops the tail; with tearing enabled it
keeps a random-length prefix of the tail instead. The WAL, which is shared
code, frames each record as `length | crc32 | payload`, and on replay cuts the
file at the first record that is short or fails its checksum.

The model assumes an honest disk: synced bytes are never lost or corrupted.
Raft itself assumes this; it is listed under limitations.

### 7.5 Buggify

A few sites in shared code ask an injected `Buggify(site)` (passed in through
config like `bugs.Flags`, because a global would be shared by parallel
simulations) and, when it returns true,
take a legal but unusual path: a very short election timeout, a delayed apply,
a heartbeat skipped. In real mode it always returns false. In simulation it is
enabled per site per seed, then fires with low probability from the `buggify`
stream.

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

Closed-loop clients bound concurrency at the number of clients (default 5),
which keeps the linearizability search fast.

### 8.3 Checkers

After every step, incremental so cost is proportional to what changed. Checks
use facts that left the node or are durable. In-memory state alone can
legally roll back: a node that crashes before its fsync may restart with a
lower term and vote again, because the first vote was never sent.

| Check | Paper property | How |
|---|---|---|
| At most one leader per term | Election Safety | `term -> leader` map |
| A node votes for at most one candidate per term | (Figure 2, RequestVote) | `(node, term) -> candidate` from sent messages, kept across restarts; sending `RequestVote` counts as a vote for itself |
| Terms and commit index never decrease | | per-node last seen, within one boot |
| Same `(index, term)` means same entry and same prefix | Log Matching | `(index, term) -> chained hash` |
| A committed entry is in every later leader's log | Leader Completeness | `index -> entry hash` once committed |
| No two nodes apply different entries at an index | State Machine Safety | `index -> entry hash` once applied |
| Same KV state hash at the same applied index | | `index -> state hash`; the hash covers the dedup table |

At the end of a run: Porcupine over the history, partitioned per key, with a
model of `absent | value` and operations get, put, delete, cas. Porcupine's
wall-clock timeout is the one place real time touches a verdict; a timeout is
reported as `unknown`, never as pass or fail, and history size is bounded so
it should not happen.

Liveness: after the calm phase starts, a leader exists within a fixed virtual
time and every outstanding client operation completes within a fixed virtual
time.

### 8.4 Determinism test

Every seed is run twice in the same process and the SHA-256 of the full trace
must match. A second test parses the deterministic packages and fails on `go`
and `select` statements, on imports of `time`, `sync`, `os` and `net`, and on
package-level `math/rand/v2` functions.

## 9. Planted bugs

`bugs.Flags` is a struct passed in through config, not a set of globals
**(call)**, so parallel sweeps in one process can run different bugs.

| # | Bug | Lives in | Caught by | Needs |
|---|---|---|---|---|
| 1 | Vote sent before the term and vote are durable | driver | one-vote-per-term | crash + restart |
| 2 | Commit an old-term entry by counting replicas | raft | Leader Completeness | Figure 8: leader crashes and small `AppendEntries` |
| 3 | Skip the `prevLogTerm` check | raft | Log Matching | divergent logs |
| 4 | Apply entries before they are committed | raft/driver | State Machine Safety | leader change with uncommitted tail |
| 5 | Dedup table left out of the snapshot | kv | state hash at applied index; Porcupine | snapshot + restart + client retry |
| 6 | Leader answers reads locally | raft/driver | Porcupine | partitioned leader reachable by a client |
| 7 | Don't truncate a conflicting follower log | raft | Log Matching | divergent logs |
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
discussed, not hidden.

Each bug gets a test that sweeps seeds with the flag on, asserts at least one
failure within a fixed budget, and records the measured seeds-to-first-failure.

## 10. Replay and shrinking

`quorum sim --seed N --trace` prints one line per event: virtual time, node,
event, and what changed (`role`, `term`, `votedFor`, `commit`, `last`).

The shrinker works on the plan: first delta-debugging over chunks of plan
items, then one item at a time, keeping any removal after which the same check
still fails. It reports item and event counts before and after.

## 11. Real mode

One goroutine per process owns the driver and reads inputs from a channel:
ticks from a ticker, messages from the transport's receive goroutines, client
requests from HTTP handlers. Storage is the same WAL over `os.File` with real
`fsync`; snapshots are written to a temp file, synced, then renamed.

HTTP API: `GET /kv/{key}`, `PUT /kv/{key}`, `DELETE /kv/{key}`,
`POST /cas/{key}`, with client ID and seq as headers. A non-leader answers
with an error and a leader hint.

Docker Compose runs five nodes behind Toxiproxy. The chaos test drives load
over HTTP while toggling toxics, records a history, and checks it with the
same Porcupine model.

## 12. Open questions

1. **Real-mode transport: gRPC or length-prefixed frames over TCP?** Not
   needed until milestone 6 and reversible, since Raft messages are plain
   structs. Recommendation: gRPC, because the WAL already demonstrates
   hand-rolled framing and checksums, and gRPC is what backend interviewers
   expect to see used. Decide at milestone 6.
2. **Confirm the module path** `github.com/gauriiiiiiiiiiii/quorum`. Used since
   milestone 1; changing it is a search and replace.

## 13. Known limitations (to carry into the README)

- Honest-disk assumption: no lost or corrupted fsynced data, no lying fsync.
- Fixed membership.
- No PreVote: a node returning from a partition disrupts the current leader
  once.
- One fsync per `Ready`, no batching or pipelining; throughput is modest.
- The simulator tests the model of the network and disk, not the kernel.
  Real-mode chaos testing covers a much smaller space.

## 14. Decision log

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
| 2026-12-15 | RNG streams derived by name | Adding a stream keeps old seeds stable | Sequential splitting |
| 2026-12-15 | Message types named after the paper's RPCs | Easier to follow next to Figure 2 | etcd-style short names |
| 2026-12-15 | Check votes from sent messages, not `Status` | No false alarms once crashes exist | Read `votedFor` after each step |
| 2026-12-15 | Cap entries per `AppendEntries` | Without it bug 2 cannot be observed | Send the whole tail |
| 2026-12-15 | Crash target may be "current leader" | Plan is fixed before anyone leads | Fixed node IDs only |
| 2026-12-15 | Planted bugs must be caught within 1,000 ordinary seeds | Makes "bounded" testable | A custom setup per bug |
