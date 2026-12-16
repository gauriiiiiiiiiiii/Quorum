# Quorum: build plan

Companion to [DESIGN.md](DESIGN.md).

Status: **all six milestones are done.** This is the plan as it was written
before the work, kept as a record. Where the code went another way, DESIGN.md is
right. Milestone 1 was planned in detail. The later ones were outlines, and were
built in one go at the owner's request instead of stopping for review after
each. The main differences from the plan:

- `env.File` became `env.Disk` with four calls and no errors.
- Random streams for choices during a run were replaced by `dice` (DESIGN 7.2).
- Two more faults, crash-on-sync and leader-churn, to reach planted bugs 1 and 2.
- Fast log back-up, a stretch goal, is included. The other stretch goals are not
  built.

## Working agreement

- Plan before code, one milestone at a time, wait for an OK.
- Tests first for Raft rules: write the table-driven test, watch it fail, then
  write the code.
- Small files, short functions, comments only for the "why".
- Numbers in docs are measured, never estimated. They go in
  `docs/BENCHMARKS.md`.
- New ideas go in `docs/IDEAS.md`, not into the code.
- Each milestone note has: concepts in plain English with paper section
  references, design choice and alternatives, five interview questions with
  short answers.

## Milestone map

| # | Milestone | Adds | Done when |
|---|---|---|---|
| 1 | Leader election + first simulator | `raft` (election), `sim` core, `check` (election), CLI `sim`/`sweep` | 1,000 seeds with drops and partitions pass; every seed deterministic |
| 2 | Log replication + sim disk | replication, commit rule, `kv`, `driver`, `wal`, sim disk, crash/restart | 1,000 seeds with crashes pass; bugs 1–4, 7, 8 each caught |
| 3 | Clients + linearizability | sessions, dedup, ReadIndex, `workload`, Porcupine | 1,000 seeds pass Porcupine; bug 6 caught |
| 4 | Full fault model + replay | all net/disk faults, torn writes, chaos/calm, liveness, readable trace | 10,000-seed sweep passes; failing seeds replay identically |
| 5 | Snapshots + shrinking | compaction, InstallSnapshot, `shrink`, CI sweeps | bug 5 caught; shrinker before/after counts reported |
| 6 | Real mode + ship | `real`, Docker Compose + Toxiproxy, bench, README, CI | chaos test passes Porcupine; real benchmark numbers recorded |

---

## Milestone 1: leader election + first simulator

### Scope

In: terms, votes, randomized election timeout, heartbeats (empty `AppendEntries`),
stepping down on a higher term; event loop, virtual clock, named RNG streams,
sim network with delay, drop and two-group partition; fault plan; election
checkers; trace hash; determinism test; CLI `sim` and `sweep`.

Out: log entries, persistence, crashes, clients. `Propose` exists but returns
an empty `Ready` until milestone 2. The vote request already carries
`LastLogIndex`/`LastLogTerm` (always zero) so the message shape does not
change later.

Planted bug 8 is added now, one milestone early, as proof that the checker
can fail.

### Files

```
go.mod                               module github.com/gauriiiiiiiiiiii/quorum, go 1.25
internal/env/env.go                  Rand interface (IntN)
internal/bugs/bugs.go                Flags{ResetVoteSameTerm bool} + ByName()
internal/raft/types.go               NodeID, Role, Message, MsgType, HardState, Ready, Status, Config
internal/raft/node.go                Node, New, Tick, Step, Propose (stub), Status
internal/raft/election.go            becomeFollower/Candidate/Leader, vote handling, heartbeat handling
internal/raft/node_test.go           table-driven unit tests
internal/sim/time.go                 Time (µs), durations
internal/sim/queue.go                event heap ordered by (time, seq)
internal/sim/rng.go                  Stream(seed, name)
internal/sim/plan.go                 Plan, FaultWindow, GeneratePlan(seed, cfg)
internal/sim/network.go              decides delay, loss and partition for each message
internal/sim/trace.go                trace hash (SHA-256) + optional readable lines
internal/sim/sim.go                  Run(seed, plan, opts) Result
internal/sweep/sweep.go              many seeds in parallel; shared by CLI and tests
internal/sim/*_test.go               queue order, stream stability, network, plan
internal/check/election.go           one leader per term; one vote per (node, term); term never decreases
internal/check/election_test.go
cmd/quorum/main.go                   cobra root
cmd/quorum/sim.go                    quorum sim --seed N [--trace] [--nodes 3|5]
cmd/quorum/sweep.go                  quorum sweep --seeds N --parallel P [--bug name]
test/purity_test.go                  no goroutines / time / global rand in deterministic packages
test/sweep_test.go                   1,000 seeds pass, each is deterministic, bug 8 caught within budget
docs/notes/01-leader-election.md
docs/IDEAS.md, docs/BENCHMARKS.md    created, first entries
```

### Raft node (milestone 1 subset)

```go
func New(cfg Config, restored Restored) *Node
func (n *Node) Tick() Ready
func (n *Node) Step(m Message) Ready
func (n *Node) Propose(data []byte) Ready // empty until milestone 2
func (n *Node) Status() Status            // {ID, Role, Term, VotedFor, Leader}
```

`Ready` in this milestone carries `HardState` (when term or vote changed) and
`Messages`. Nothing is persisted yet; the sim applies it in memory.

Behaviour, from Figure 2:

- Follower or candidate: `Tick` counts up; at the randomized timeout, become
  candidate, increment term, vote for self, send `RequestVote` to all peers, draw
  a new timeout.
- Any message with a higher term: adopt the term, clear `votedFor`, become
  follower, then process the message.
- Any message with a lower term: reply with the current term so the sender
  steps down; otherwise ignore.
- `RequestVote`: grant if `votedFor` is none or this candidate, and the
  candidate's log is at least as up to date. Granting resets the election
  timer.
- `RequestVoteReply`: a candidate with grants from a majority becomes leader and
  sends heartbeats at once.
- Leader: `Tick` sends a heartbeat every `HeartbeatTicks`.
- `AppendEntries` in the current term: a candidate steps down; the follower records
  the leader and resets its timer.

Timing: 10 ms per tick, heartbeat every 5 ticks, election timeout uniform in
15 to 29 ticks.

### Event loop

```go
type event struct {
    at   Time
    seq  uint64    // assigned at schedule time; total order with `at`
    kind eventKind // tick, deliver, faultStart, faultEnd
    node raft.NodeID
    msg  raft.Message
    fault int      // index into plan
}

func Run(seed uint64, plan Plan) Result {
    // 1. build nodes, each with Stream(seed, "node/<id>/timeout")
    // 2. schedule first tick per node (offset from Stream(seed, "node/<id>/phase"))
    // 3. schedule plan fault windows
    // 4. loop: pop; advance clock; dispatch; route Ready.Messages into the
    //    network; record trace; run checkers; stop on violation or at end time
    // 5. final check: after the last fault ends, exactly one leader, stable
}
```

`Result` holds: pass/fail, the violated check, virtual time, event count,
trace hash, and trace lines when requested.

### Randomness

`Stream(seed, name)` returns `rand.New(rand.NewPCG(seed, fnv64a(name)))`.
Streams in this milestone: `plan`, `node/<id>/phase`, `node/<id>/timeout`,
`net/<from>><to>`.

### Tests

Unit, table-driven (`internal/raft`):

1. Follower times out, becomes candidate, bumps term, votes for self, sends
   `RequestVote` to every peer.
2. Vote granted once per term; a second candidate in the same term is refused;
   the same candidate asking again is granted again.
3. Stale-term vote request refused and answered with the current term.
4. Higher-term message makes a leader or candidate step down and clears
   `votedFor`.
5. Candidate becomes leader on a majority and not before (3 and 5 nodes).
6. Split vote: nobody wins, timeout fires again, term increases.
7. Leader sends heartbeats every `HeartbeatTicks`; a heartbeat resets the
   follower's timer; a candidate seeing a same-term heartbeat steps down.
8. Out-of-date candidate log is refused (exercised with hand-set log
   positions).

Simulator (`internal/sim`): heap pops in `(time, seq)` order; a stream is
stable for a given name and independent of other streams; a partition blocks
cross-group delivery and heals; drop rate 1.0 delivers nothing, 0.0 delivers
everything.

Checker (`internal/check`): feeding two leaders in one term fails; feeding two
grants from one node in one term to different candidates fails; legal
sequences pass.

Whole-system (`test/`):

- **Determinism:** 1,000 seeds, each run twice, hashes equal.
- **Sweep:** seeds 1 to 1,000 with drops and partitions, 3 and 5 nodes, zero
  violations, a stable leader after faults end. `-short` runs 100.
- **Planted bug 8:** with the flag on, at least one of the first N seeds fails
  the one-vote-per-term check; N and the measured first failing seed go in
  `docs/BENCHMARKS.md`.
- **Lint:** no `go` statement, no `time` import, no package-level `math/rand`
  call in `internal/raft`, `internal/sim`, `internal/check`.

### Done when

1,000 seeds pass, every seed is deterministic, bug 8 is caught, `go vet` is
clean, the note is written, and measured sweep speed (simulated seconds per
wall second) is recorded.

---

## Milestone 2: log replication + sim disk

- `raft`: log type with base index; `Propose`; `AppendEntries` with
  `prevLogIndex`/`prevLogTerm`; conflict truncation; `nextIndex`/`matchIndex`;
  commit rule; no-op on election; `Ready.Entries` and `Ready.Committed`.
- `kv`: `Apply(cmd) result` for put, delete, cas (get added in milestone 3);
  state hash.
- `wal`: record framing with CRC32; record kinds hard-state and entry; replay.
- `driver`: the `Handle`/`SyncDone` state machine from DESIGN 6.3.
- `env`: `File`, `Transport`.
- `sim`: sim file with synced prefix and unsynced tail; fsync-done event;
  crash (drop node memory and unsynced bytes, bump incarnation) and restart
  (rebuild from WAL); crash/restart items in the plan; a background proposer
  standing in for clients.
- `raft`: at most `MaxEntriesPerMessage` entries per `AppendEntries` (bug 2
  cannot show without it).
- `check`: Log Matching, Leader Completeness, State Machine Safety, KV state
  hash equal at equal applied index, commit index monotonic within a boot. Reset
  the per-boot checks on restart.
- `bugs`: 1, 2, 3, 4, 7.
- Tests: Figure 7 follower-log cases as a table; Figure 8 as a scripted unit
  test of the commit rule; 1,000-seed sweep with crashes; one test per planted
  bug.
- Plan items can crash "whoever leads now", resolved when the event fires.
- Risk: bug 2 is rare. Measure seeds-to-catch before tuning the generator.

## Milestone 3: clients + linearizability

- `kv`: sessions (`clientID -> lastSeq, lastResult`), get; the state hash now
  covers sessions, which bug 5 relies on.
- `raft`: `ReadIndex` with round-tagged heartbeat acks; `ReadStates`; naive
  local-read path behind bug flag 6.
- `driver`: client request routing, waiting-reply table, "not leader" with
  hint.
- `workload`: closed-loop clients, retry with same seq, timeout events,
  history recorder.
- `check`: Porcupine model partitioned per key; unanswered ops as
  return-at-infinity.
- `sim`: client links faulted separately from node partitions.
- Tests: dedup unit tests; ReadIndex unit tests including the stale-ack case;
  1,000 seeds pass Porcupine; bug 6 caught.

## Milestone 4: full fault model + replay

- `sim/network`: duplicate, delay spikes, per-link rates chosen in the plan.
- `sim/disk`: torn last record, slow fsync windows.
- `wal`: replay cuts at the first short or bad-CRC record; unit tests with
  hand-corrupted files.
- `sim`: chaos then calm phases; buggify sites, injected through config.
- `check`: liveness after calm starts.
- `sim/trace`: readable lines; `quorum sim --seed N --trace`.
- Tests: 10,000-seed sweep; replay-identical test on seeds made to fail with a
  planted bug; re-run all planted-bug tests under the full fault model.
- Risk: sweep wall time. Target well under a second per seed; profile the
  checkers first if not.

## Milestone 5: snapshots + shrinking

- `kv`: snapshot encode/decode including the dedup table.
- `raft`: compaction at a log-size threshold; `InstallSnapshot` and its reply;
  `Ready.Snapshot`.
- `wal`/`env`: snapshot file via temp + sync + rename; WAL prefix drop.
- `shrink`: delta-debugging then one-at-a-time over plan items;
  `quorum shrink --seed N`.
- `bugs`: 5.
- CI: GitHub Actions with vet, unit tests, and a parallel sweep (1,000 seeds
  per push; 10,000 nightly).
- Tests: follower far behind catches up via snapshot; restart from snapshot +
  WAL tail; bug 5 caught; shrink results (before/after item and event counts)
  recorded for each planted bug.

## Milestone 6: real mode + ship

- Decide transport (DESIGN open question 1).
- `real`: transport, `os.File` disk, event-loop goroutine, HTTP API;
  `quorum node`.
- `docker-compose.yml`: five nodes + Toxiproxy; chaos test recording a history
  checked by Porcupine.
- `quorum bench`: throughput, latency percentiles, failover time; real numbers
  into `docs/BENCHMARKS.md`.
- README: problem, quick start, architecture, walk-through of a real shrunk
  trace, limitations, benchmarks.

## Stretch (only after approval)

Wrap etcd-io/raft in the same simulator; membership changes; fast log back-up.

---

## Risks

| Risk | Where | Mitigation |
|---|---|---|
| Hidden nondeterminism (map order, stray goroutine) | all | determinism test from milestone 1; lint test; sort before iterating |
| Bug 2 not found by random plans | M2 | leader-targeted crashes in the plan generator; measure before tuning |
| Checkers too slow for 10,000 seeds | M4 | incremental checks keyed by what changed; profile |
| Porcupine search blows up | M3 | closed-loop clients, few keys, per-key partition, bounded ops |
| Index arithmetic breaks at compaction | M5 | base-index log type from M2 |
| Sim and real drift apart | M6 | shared `driver` and `wal`; only `env` implementations differ |
| Shrunk run fails for a different reason | M5 | shrinker requires the same check to fail |
