# Measurements

Every number here comes from a command that was run, on 2026-12-15 or
2026-12-16, on an Apple M1 Pro with 10 cores, macOS, Go 1.25.14. Other programs and containers were
running, so expect a few percent of difference. Measure again when the code
changes.

## The real server

`quorum bench` starts the nodes in one process, with real files and real
connections. **All nodes share one disk and one machine.** This makes the
numbers worse than separate disks would, and hides the network.

50 % reads, 100-byte values, 10 seconds each:

| Nodes | Clients | Reads/s | Writes/s | Read p50 / p99 | Write p50 / p99 |
|---|---|---|---|---|---|
| 3 | 1 | 85 | 84 | 0.42 / 3.67 ms | 10.99 / 20.15 ms |
| 3 | 32 | 378 | 385 | 42.07 / 64.51 ms | 42.94 / 65.18 ms |
| 3 | 256 | 3,038 | 3,022 | 41.48 / 68.82 ms | 40.67 / 67.95 ms |
| 5 | 32 | 274 | 278 | 55.45 / 97.91 ms | 57.11 / 98.76 ms |
| 5 | 256 | 2,343 | 2,291 | 53.80 / 98.05 ms | 53.03 / 90.14 ms |

One kind of operation only, 3 nodes, 32 clients:

| | Per second | p50 / p99 |
|---|---|---|
| Only reads | 47,469 | 0.54 / 2.41 ms |
| Only writes | 717 | 44.98 / 64.77 ms |

Command: `quorum bench --nodes N --clients C --reads R --failovers 0`.

**What limits it: the disk sync.** One sync alone takes about 4 ms. But when
several files are synced at the same moment, each takes longer:

| Files synced at once | 1 | 2 | 3 | 5 |
|---|---|---|---|---|
| Median | 5.9 ms | 8.5 ms | 11.5 ms | 15.4 ms |

(a small separate program, 2,000 bytes per write). Under load, a sync in a
3-node cluster took 10.3 ms on average. A write with 32 clients takes about four
times that: it waits for a sync that is already running, then for one on the
leader, then for the followers.

**Why more clients give more throughput.** All writes that wait share the next
sync. With 256 instead of 32 clients, throughput is about eight times higher and
the median latency is about the same.

**Why reads are slow next to writes.** A read writes nothing, but a node does
nothing else while it syncs, so the read waits as well. Without writes it takes
half a millisecond.

**A change that did not help.** Sending all waiting writes in one message,
instead of one message each, made no clear difference with 32 clients (810
operations per second before, 726 after, and 763 in the run above; the runs
differ that much anyway). It was kept because it sends fewer messages.

### Failover

The leader is stopped, and the time until the next write succeeds is measured.
20 times each, `--clients 32 --failovers 20`, default tick of 20 ms:

| Nodes | Median | Worst |
|---|---|---|
| 3 | 609 ms | 1.38 s |
| 5 | 599 ms | 913 ms |

Most of it is the election timeout of 300 to 580 ms. A smaller `--tick` makes it
shorter, at the risk of needless elections.

### Snapshots

A node that was away gets a snapshot over a connection limited to 12 MB/s (about
100 Mbit/s), while a client keeps writing. Default tick of 20 ms:

| Snapshot | In one message (before) | In chunks of 256 KiB |
|---|---|---|
| 2 MB | 0.7 s | not measured |
| 10 MB | **never**: stopped after 60 s, term 1 to 145 | 2.9 s, no election |
| 30 MB | **never**: stopped after 60 s, term 1 to 143 | 7.1 s, no election |
| 100 MB | not measured | 42.6 s, term 1 to 9 |

The elections at 100 MB have another cause: the leader saves its own snapshots
meanwhile, and does nothing else while it does. How long that takes (the median
of five, on this machine's SSD):

| Store | 10 MB | 50 MB | 100 MB | 200 MB |
|---|---|---|---|---|
| Values of 100 KiB | 27 ms | 61 ms | 101 ms | 173 ms |
| Values of 100 bytes | 51 ms | 233 ms | not measured | not measured |

An election timeout is at least 300 ms. `TestLargeSnapshotOverSlowLink` repeats
the first experiment with 8 MB; the other numbers come from small separate
programs.

## The simulator

| What | Command | Result |
|---|---|---|
| Large sweep | `quorum sweep --seeds 100000` | **0 failed**, 1,157,734,242 events, 2,000,000 simulated seconds in 198.40 s |
| Sweep, 10 workers | `quorum sweep --seeds 10000` | 0 failed, 115,963,606 events in 22.62 s |
| Sweep, 1 worker | `quorum sweep --seeds 1000 --parallel 1` | 0 failed, 11,537,015 events in 9.41 s |

That is about 23 simulated days in three and a half minutes. Ten workers are about four
times as fast as one.

### Planted bugs

First 1,000 seeds, `quorum sweep --seeds 1000 --bug NAME`. "Shrunk" is
`quorum shrink` on the first failing seed. Items are faults plus client
operations.

| Bug | Failing seeds | First | Check that fails there | Items | Events until failure |
|---|---|---|---|---|---|
| `vote-before-persist` | 99 | 14 | `one-vote-per-term` | 65 to 3 | 4,235 to 3,450 |
| `commit-old-term` | 2 | 138 | `leader-completeness` | 123 to 15 | 2,614 to 1,891 |
| `skip-prev-term-check` | 298 | 3 | `log-matching` | 156 to 8 | 2,120 to 3,227 |
| `apply-uncommitted` | 1,000 | 1 | `state-machine-safety` | 109 to 0 | 183 to 79 |
| `forget-sessions` | 748 | 1 | `same-state` | 109 to 11 | 1,705 to 3,475 |
| `local-reads` | 72 | 19 | `linearizability` | 101 to 7 | 14,680 to 6,170 |
| `keep-conflicts` | 451 | 3 | `log-matching` | 156 to 7 | 4,150 to 3,665 |
| `reset-vote-same-term` | 155 | 8 | `one-vote-per-term` | 156 to 5 | 4,275 to 2,224 |

For two bugs the events until the failure grew. The shrinker looks for few
causes, not for a short time.

## The Docker chaos test

Five containers, Toxiproxy on every directed link, 16 clients, 24 disturbances
(8 kinds, 3 times each), about 2 minutes.
`go test -tags chaos -run TestDockerChaos -v ./test`:

| Code | Operations | Unanswered | Result |
|---|---|---|---|
| Correct | 61,082 | 0 | linearizable |
| Correct | 78,764 | 0 | linearizable |
| Correct, 2026-12-16 | 88,751 | 0 | linearizable |
| `local-reads` planted | 72,860 | 0 | **caught** |
| `local-reads` planted | 79,978 | 0 | **caught** |
| `forget-sessions` planted | 87,621 | 0 | not caught |
| `vote-before-persist` planted | 80,550 | 0 | not caught |

The runs without a date are from 2026-12-15. The last two lines show why the simulator is needed. `vote-before-persist` cannot
even be caught this way: killing a process does not lose data that the operating
system still holds, only a power cut does. The simulator finds both, in seconds.

An earlier version of this test did not catch `local-reads` either. See
[note 03](notes/03-clients-and-linearizability.md).
