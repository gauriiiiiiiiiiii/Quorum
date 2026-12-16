# Quorum

A replicated key-value store built on Raft, and a deterministic simulator that
tries to break it. Any failure can be replayed from one number.

```
$ quorum sweep --seeds 100000
100000 seeds, 0 failed, 1157734242 events, 2000000 simulated seconds in 198.40s
```

**New here?** [docs/PROJECT-EXPLAINED.md](docs/PROJECT-EXPLAINED.md) explains the
whole project in simple English, without assuming that you know Raft.

## What it does

Raft bugs need a crash, a late message and an election in just the wrong order.
Ordinary tests miss them. Quorum runs the cluster in a simulator that controls
time, network, disk and luck, so it creates those situations all the time and
repeats any run exactly.

- **Raft from the paper**, without a Raft library: elections, replication,
  snapshots, linearizable reads, client sessions.
- **Eight kinds of faults and twelve checks**, including linearizability with
  [Porcupine](https://github.com/anishathalye/porcupine).
- **Eight planted bugs**, all caught, to show that the checks can fail.
- **A shrinker** that cuts a failing run down to the parts that matter. In
  [this example](docs/examples/stale-read.md), 134 steps become 8.
- **A real cluster** with gRPC, HTTP and Docker Compose.

## Quick start

Simulator (Go 1.25):

```sh
go build -o bin/quorum ./cmd/quorum
./bin/quorum sweep --seeds 10000                # 10,000 different runs
./bin/quorum shrink --seed 81 --bug local-reads # make a failure small
```

Real cluster (Docker):

```sh
docker compose up --build --detach --wait
curl localhost:18001/status                     # {"leader":2, ...}
curl -X PUT localhost:18002/kv/city -d Pune     # port 1800<leader>
curl localhost:18002/kv/city                    # {"ok":true,"value":"Pune"}
docker compose down --volumes                   # stop, and delete the data
```

Tests: `go test ./...`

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

The simulator and the real server run the same Raft, storage and client code.

## Results

Apple M1 Pro, all nodes on **one machine and one disk**:

| | |
|---|---|
| Simulator | 100,000 seeds, 1.16 billion events, 0 failed |
| 3 nodes, 256 clients, half reads | 3,038 reads/s and 3,022 writes/s |
| 3 nodes, 32 clients, only reads | 47,469 reads/s, p50 0.54 ms |
| Failover, 3 nodes | median 609 ms, worst of 20: 1.38 s |

## Limitations

This is a learning project. Members are fixed, there is no TLS or login, and all
data must fit in memory. Passing seeds are evidence, not proof. The full list is
in [docs/DESIGN.md](docs/DESIGN.md#12-known-limitations).

## Documents

- [PROJECT-EXPLAINED.md](docs/PROJECT-EXPLAINED.md): the whole project in simple English
- [DESIGN.md](docs/DESIGN.md): decisions, reasons, alternatives
- [OPERATIONS.md](docs/OPERATIONS.md): running it, HTTP interface, backups
- [BENCHMARKS.md](docs/BENCHMARKS.md): all measurements, with commands
- [notes/](docs/notes): one note per milestone, with interview questions

## License

[MIT](LICENSE)
