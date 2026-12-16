# Quorum

A replicated key-value store built on Raft, and a deterministic simulator that
tries to break it. Any failure can be replayed from one number.

```
$ quorum sweep --seeds 100000
100000 seeds, 0 failed, 1157205767 events, 2000000 simulated seconds in 236.83s

$ quorum sweep --seeds 100 --bug local-reads      # with a bug planted on purpose
seed 19 at 20.000000s: linearizability: no order of the 44 operations on key "k2" explains their results
...
```

**New here?** [docs/PROJECT-EXPLAINED.md](docs/PROJECT-EXPLAINED.md) explains the
whole project in simple English, without assuming that you know Raft.

## The problem

Raft is easy to get almost right. The remaining mistakes need a crash, a delayed
message and an election in just the wrong order, so ordinary tests miss them,
and when one does show up, it cannot be repeated.

Quorum runs the cluster inside a simulator that controls time, network, disk and
luck. It creates those bad situations all the time, checks Raft's rules after
every event, and repeats any run exactly. The real server runs the same Raft,
storage and client code; only files and sockets are added.

- **Raft from the paper**, without a Raft library: elections, replication,
  snapshots, linearizable reads (ReadIndex), client sessions, fast log back-up.
- **Eight kinds of faults**: partitions, lost, doubled and late messages, slow
  disks, crashes, crashes during a disk write, and leaders that keep dying.
- **Eleven checks**, among them the safety properties of the Raft paper and
  linearizability with [Porcupine](https://github.com/anishathalye/porcupine).
- **Eight planted bugs**, each found within 1,000 seeds, to show that the checks
  can fail.
- **A shrinker** that cuts a failing run down to the parts that matter.
- **A real cluster** with gRPC, HTTP and Docker Compose, tested with Toxiproxy
  and killed, frozen and isolated containers.

## Quick start

Simulator (Go 1.25):

```sh
go build -o bin/quorum ./cmd/quorum
./bin/quorum sim --seed 1 --steps 40 --trace    # watch the first events of a run
./bin/quorum sweep --seeds 10000                # 10,000 different runs
./bin/quorum shrink --seed 81 --bug local-reads # make a failure small
```

Real cluster (Docker):

```sh
docker compose up --build --detach --wait
curl localhost:18001/status                     # {"leader":2, ...}
curl -X PUT localhost:18002/kv/city -d Pune     # port 1800<leader>
curl localhost:18002/kv/city                    # {"ok":true,"value":"Pune"}
docker compose kill node2                       # kill the leader, ask another node
docker compose down --volumes
```

Other ways to run it, the HTTP status codes and backups are in
[docs/OPERATIONS.md](docs/OPERATIONS.md).

Tests:

```sh
go test ./...                                   # includes 1,000 seeds and the planted bugs
go test -tags chaos -run TestDockerChaos -v ./test   # needs Docker, about 2.5 minutes
```

## Architecture

```
            simulator                                   real server
 ┌───────────────────────────────┐          ┌───────────────────────────────┐
 │ virtual time, network, disk   │          │ clock, gRPC, HTTP, files      │
 │ faults, clients, checks       │          │ one goroutine owns the node   │
 └───────────────┬───────────────┘          └───────────────┬───────────────┘
                 └────────────────────┬─────────────────────┘
                          ┌───────────▼───────────┐
                          │ driver                │  save, sync, then send and apply
                          ├───────┬───────┬───────┤
                          │ raft  │ kv    │ wal   │  pure code: no clock, no I/O,
                          └───────┴───────┴───────┘  no goroutines
```

`raft` is a state machine: an input goes in, and what has to be saved, sent and
applied comes out. `driver` does these things in the safe order. Because neither
touches the outside world, the simulator can decide everything that happens.

Every decision, with the alternatives, is in [docs/DESIGN.md](docs/DESIGN.md).

## A real bug, step by step

`local-reads` is a bug that people really write: the leader answers reads from
its own memory without checking that its knowledge is up to date. Seed 81 finds
it. The shrinker needs 60 runs to cut it down:

```
$ quorum shrink --seed 81 --bug local-reads
linearizability: no order of the 2 operations on key "k1" explains their results

                               before    after
faults + client operations        134        8
events until failure             8925     1575
trace lines                      2520      265
```

Six faults and two operations are left: one `put` and one `get`. These are the
lines of the trace that tell the story, with entries in the log written as
index/term:

```
0.383643s  n1   request from c1: put k1=c1-2 (seq 1)                | last 1->2
0.396121s  n3   AppendEntries from n1, after 1/t1 add 2/t1, commit 1  | last 1->2
0.408559s  n1   AppendEntriesReply from n3, term 1, match 2         | commit 1->2
0.413867s  c1   answer from n1: ok, ok=true
0.822463s  sim  START crash n1
```

Client 1 writes `k1`. Leader n1 stores it as entry 2, n3 stores it as well, and
that is a majority of three. The client gets its "ok". Then n1 crashes. For some
time, leaders come and go, and n3 is restarted.

```
3.416447s  n3   RequestVoteReply from n1, term 11, granted          | candidate->leader, last 3->4
3.442273s  n3   request from c4: get k1
3.459356s  n3   AppendEntriesReply from n1, term 11, match 4        | commit 0->4
3.471530s  c4   answer from n3: ok, ok=false
```

n3 wins the election, as it should: it has entry 2. But after its restart it does
not know *which* of its entries are committed. Its commit index is 0, so its
store is still empty. At this moment client 4 asks for `k1`. n3 answers
`ok=false`: no such key. Only 17 ms later it learns that everything up to entry 4
is committed. The answer was already on its way.

**A confirmed write was gone.** No order of the two operations explains that, so
Porcupine rejects the history.

The correct code does two things before it answers (Ongaro's thesis, 6.4). A new
leader first commits an entry of its own term, which settles everything before
it. And it asks a majority whether it still leads. The same eight items without
the planted bug pass.

Run it yourself: `quorum sim --replay docs/examples/stale-read.json --trace`.

## Results

Apple M1 Pro, all nodes on **one machine and one disk**. Details, commands and
explanations are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

| | |
|---|---|
| Simulator, correct code | 100,000 seeds, 1.16 billion events, 0 failed, 237 s |
| Planted bugs | 8 of 8 found; first failing seeds 1 to 138 |
| Docker chaos test | 2 runs, 61,082 and 78,764 operations, all answered, linearizable |
| 3 nodes, 256 clients, half reads | 2,406 reads/s and 2,394 writes/s, p50 about 51 ms |
| 3 nodes, 32 clients, only reads | 55,336 reads/s, p50 0.48 ms |
| Failover, 3 nodes | median 647 ms, worst of 20: 1.01 s |

The disk sync limits writes. The Docker test is much weaker than the simulator:
of three planted bugs tried, it caught one.

## Limitations

- Members are fixed. A node that lost its disk cannot be replaced.
- No TLS and no login. Use it only in a private network.
- All data is in memory, and a snapshot writes all of it at once.
- It trusts the disk: synced data is assumed to stay intact.
- The simulator tests a model of the network and the disk, not the kernel, gRPC
  or HTTP. The Docker test covers those, but in far fewer situations.
- Passing seeds are evidence, not proof.

It is a learning project. Use etcd for data that matters. The full list is in
[docs/DESIGN.md](docs/DESIGN.md#12-known-limitations), ideas for later in
[docs/IDEAS.md](docs/IDEAS.md).

## Documents

| | |
|---|---|
| [PROJECT-EXPLAINED.md](docs/PROJECT-EXPLAINED.md) | The whole project in simple English |
| [DESIGN.md](docs/DESIGN.md) | Decisions, reasons, alternatives |
| [OPERATIONS.md](docs/OPERATIONS.md) | Running it, HTTP codes, backups |
| [BENCHMARKS.md](docs/BENCHMARKS.md) | All measurements, with commands |
| [notes/](docs/notes) | One note per milestone, with interview questions |
