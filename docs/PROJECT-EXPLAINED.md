# Quorum explained from the beginning

This document explains the whole project in simple English. You need to know
how to program. You do not need to know Raft or distributed systems.

**Contents**

1. [The project in one minute](#1-the-project-in-one-minute)
2. [The problem](#2-the-problem)
3. [Words you need](#3-words-you-need)
4. [How Raft works](#4-how-raft-works)
5. [The life of a write](#5-the-life-of-a-write)
6. [The life of a read](#6-the-life-of-a-read)
7. [What happens when things break](#7-what-happens-when-things-break)
8. [The simulator](#8-the-simulator)
9. [How we know that the tests work](#9-how-we-know-that-the-tests-work)
10. [The shrinker](#10-the-shrinker)
11. [The real server](#11-the-real-server)
12. [Where to find what](#12-where-to-find-what)
13. [Try it yourself](#13-try-it-yourself)
14. [What it cannot do](#14-what-it-cannot-do)
15. [How to talk about it in an interview](#15-how-to-talk-about-it-in-an-interview)

---

## 1. The project in one minute

Quorum is two things.

**A small database.** It stores keys and values, like `city = Pune`. It runs on
3 or 5 machines at the same time. If one machine dies, the others continue and
no confirmed data is lost. The machines agree with each other using an
algorithm called **Raft**.

**A test machine for that database.** Distributed systems have bugs that show
up once in a million runs, when three things go wrong at the same moment. The
**simulator** runs the whole cluster inside one program, breaks things on
purpose, and checks after every step that nothing is wrong. Everything depends
on one number, the **seed**. The same seed always gives exactly the same run.
So a bug that was seen once can be seen again as often as you like.

The second part is what makes this project special. Many people have written
Raft. Few can show how they know that it is correct.

## 2. The problem

Suppose your data is on one machine. The machine dies, and your data is gone,
or at least your service is.

So you keep copies on three machines. Now you have new questions:

- Two users change the same key at the same time, on different machines. Who
  wins?
- The network between the machines breaks. Both halves still run. May both
  accept writes?
- A machine was off for an hour. How does it learn what it missed?
- A user was told "saved", and then the machine that said so died. Is the data
  still there?

Raft answers all of these. The main idea is **majority**. Nothing is decided
until more than half of the machines agree. Two halves of a broken network
cannot both have more than half of the machines, so they cannot decide
different things.

| Machines | Majority | May fail |
|---|---|---|
| 3 | 2 | 1 |
| 5 | 3 | 2 |

The word *quorum* means the number of members needed for a valid decision. That
is where the name comes from.

## 3. Words you need

| Word | Meaning |
|---|---|
| **Node** | One machine (or one process) of the cluster |
| **Leader** | The one node that takes all requests |
| **Follower** | A node that copies what the leader does |
| **Candidate** | A node that wants to become leader |
| **Term** | A number that goes up with every election, like "the 7th government" |
| **Log** | A list of all changes, in order |
| **Entry** | One line in that list |
| **Committed** | Stored on a majority and final: it can never be lost |
| **Apply** | Really change the data, as the entry says |
| **Snapshot** | A copy of all data at one moment, so that old log entries can go |
| **Sync (fsync)** | Force data onto the disk, so that it survives a power cut |
| **Linearizable** | The cluster behaves as if it were a single machine |

## 4. How Raft works

### Choosing a leader

All nodes start as followers. The leader sends a **heartbeat** ("I am alive")
several times per second. Each follower has a timer with a random length. If the
timer ends without a heartbeat, the follower thinks that the leader is dead:

1. It raises the term number by one and becomes a candidate.
2. It votes for itself and asks the others for their vote.
3. If a majority says yes, it is the new leader.

Each node has **one vote per term**. Two candidates cannot both get a majority,
because at least one node would have to vote twice.

The timers are random, so usually one node wakes up first and wins before the
others even start.

A node refuses to vote for a candidate whose log is *older* than its own. This
small rule protects the data. A committed entry is on a majority of nodes, and
a winner needs votes from a majority. These two groups always share a node, and
that node would refuse a candidate that does not have the entry.

### Copying the log

The leader writes every change into its log and sends it to the followers. With
each message it also says: "the entry before this one is number 41, from term
7". A follower that has something else at number 41 says no. The leader then goes
back to the place where both logs agree, and sends everything after it again.

If a majority has stored an entry, the leader calls it **committed**. Then all
nodes apply it. Same changes in the same order give the same data everywhere.

### One famous trap

A new leader may find old entries from an earlier leader that are already on a
majority. Can it call them committed? **No.** The Raft paper shows in Figure 8
how such an entry can still be overwritten. The leader must first get an entry
*of its own term* onto a majority. This also makes the older ones safe.

So every new leader in Quorum starts by writing an empty entry.

## 5. The life of a write

You run `curl -X PUT localhost:18002/kv/city -d Pune`.

```
 client            leader                    followers
   │  PUT city=Pune  │                            │
   ├────────────────>│ 1. add to log              │
   │                 │ 2. sync to disk            │
   │                 │ 3. send the entry ────────>│
   │                 │                            │ 4. check, add to log
   │                 │                            │ 5. sync to disk
   │                 │<──────────── "stored" ─────┤
   │                 │ 6. majority? committed!    │
   │                 │ 7. apply: city = Pune      │
   │<─────── ok ─────┤                            │
   │                 │ 8. "committed up to 42" ──>│ 9. apply as well
```

Three details matter:

- **Save first, then speak.** A node says "stored" only after the sync. Else it
  could promise something, lose power, and forget it.
- **The answer comes after the majority.** If the leader dies right after "ok",
  another node has the entry, and only such a node can win the next election.
- **Many writes share one sync.** A sync takes milliseconds. While it runs, new
  writes wait, and then all of them are stored together. This is called *group
  commit*.

**What if the answer gets lost?** The client does not know whether its write
happened. It sends it again with the same client ID and the same sequence
number. The store remembers the last number of each client. If it has seen the
number before, it gives the old answer again and changes nothing. So a write
happens once, even if it is sent five times.

## 6. The life of a read

Reading looks easy: the leader has the data, so it just answers. But there is a
trap. Maybe the network around this leader broke a second ago. The others have
already elected a new leader and changed the data. The old leader knows nothing
about it and would answer with **old data**.

So the leader first asks the others: "Am I still your leader?" If a majority
says yes, it can answer. Nothing is written to disk for this, so reads are much
faster than writes when the cluster is not busy. This method is called
**ReadIndex**.

## 7. What happens when things break

| Trouble | What Quorum does |
|---|---|
| A follower dies | Nothing changes for users. It catches up when it is back |
| The leader dies | After a short time (see [BENCHMARKS.md](BENCHMARKS.md)) a new one is elected. Clients retry and find it |
| The network splits | The side with the majority continues. The other side refuses to answer |
| More than half of the nodes die | The cluster stops, and continues when enough nodes are back. It prefers no answer to a wrong one |
| Power fails in the middle of a disk write | The half-written record has a wrong checksum and is ignored. Nobody was promised anything because of it |
| A node was away for a long time | It gets a snapshot, in small pieces, and then the rest of the log |
| A disk reports a write error | The node stops at once. It cannot trust its disk, and the others continue |

## 8. The simulator

### The idea

A normal program depends on many things you do not control: the clock, the
network, which thread runs first. That is why some bugs appear on Monday and
never again.

In the simulator, the program controls all of it:

- **Time** is a number. The simulator moves it forward from event to event.
  Nobody really waits. 20 simulated seconds take a few milliseconds.
- **The network** is a list of messages with arrival times.
- **The disk** is a piece of memory that knows which bytes were synced.
- **Luck** comes from the seed.
- There is only one thread, so nothing can happen in a surprising order.

The important point: the simulator runs the **same Raft code, the same storage
code and the same client code** as the real server. Only the disk and the
network behind it are replaced.

### One run

```
seed 81 ──> plan: 3 nodes; partition at 1.28 s; crash at 0.82 s; client 1 writes k1 ...
              │
              ▼
        ┌─> take the next event ──> give it to a node ──> collect what it sends
        │                                                      │
        └──────────── check all rules <────────────────────────┘
```

Every run has 10 seconds of **chaos** and 10 seconds of **calm**. During the
chaos, networks split, messages get lost, doubled and delayed, disks become
slow, and nodes crash, sometimes in the middle of a disk write. In the calm part
the cluster must recover and answer everybody.

### What is checked

After every event:

- There is never more than one leader in a term.
- Nobody votes twice in a term.
- Logs that should be equal are equal.
- A committed entry never disappears or changes.
- All nodes have the same data after the same entry.

At the end:

- There is a stable leader, every client got its answer, and no node is left
  behind.
- The answers are **linearizable**. A tool called *Porcupine* looks at all calls
  and answers and tries to find an order that explains them. If there is none,
  somebody saw something impossible.

## 9. How we know that the tests work

A test that always passes may be a good test of good code, or a useless test.
To find out, the project contains **eight bugs on purpose**. They are behind
switches and are off by default. Each is a mistake that people really make:

| Switch | The mistake |
|---|---|
| `vote-before-persist` | Sends the vote before it is on disk |
| `commit-old-term` | Walks into the Figure 8 trap |
| `skip-prev-term-check` | Does not compare the entry before |
| `apply-uncommitted` | Applies changes before they are final |
| `forget-sessions` | Leaves the client numbers out of snapshots |
| `local-reads` | Reads without asking "am I still the leader?" |
| `keep-conflicts` | Does not remove wrong entries from a follower's log |
| `reset-vote-same-term` | Forgets its vote in the middle of a term |

The simulator finds every one of them within 1,000 seeds. A test makes sure
that this stays true.

We did the same with the Docker test, and it was worth it. The first version
passed, but it also passed with `local-reads` switched on. It was too weak.
After two changes it catches that bug. It still misses two others that the
simulator finds in seconds, which shows why the simulator exists. [Note 03](notes/03-clients-and-linearizability.md)
tells the story.

## 10. The shrinker

Seed 81 finds the bug `local-reads`. But its plan has 134 faults and client
operations, and the trace has 2,514 lines. Nobody wants to read that.

The shrinker removes half of the plan and runs it again. Does it still fail? Then
that half was not important. It continues like this until nothing more can be
removed. For seed 81, **8 of 134** items are left, and the trace has 265 lines.
[This example](examples/stale-read.md) walks through the result.

## 11. The real server

The real server takes the same core and connects it to the world:

```
        HTTP clients                     other nodes
             │                                │
      ┌──────▼──────┐                 ┌───────▼──────┐
      │  HTTP API   │                 │ gRPC streams │
      └──────┬──────┘                 └───────┬──────┘
             └──────────> one loop <──────────┘
                             │
                      ┌──────▼──────┐
                      │   driver    │   tested by the simulator
                      │ raft kv wal │
                      └──────┬──────┘
                       files with fsync
```

One loop owns all state and handles one batch after the other. So there are no
locks around the Raft code, and it behaves like in the simulator.

**Docker Compose** starts five nodes. A second file puts **Toxiproxy** between
them, a tool that can slow down or cut connections. The chaos test uses it,
kills and freezes containers as well, and checks all answers with Porcupine.

## 12. Where to find what

| Folder | What is in it | Start with |
|---|---|---|
| `internal/raft` | The algorithm. No disk, no network, no clock | `node.go`, then `election.go`, `replication.go`, `reads.go` |
| `internal/kv` | The data and the client sessions | `store.go` |
| `internal/wal` | The file format | `wal.go` |
| `internal/driver` | Connects Raft, disk and store: save, then send, then apply | `driver.go` |
| `internal/workload` | What a client does: find the leader, retry | `client.go` |
| `internal/sim` | The simulator | `plan.go`, then `sim.go` |
| `internal/check` | The rules | `election.go`, `replication.go`, `linearizable.go` |
| `internal/shrink`, `internal/sweep` | Make a failure small; run many seeds | |
| `internal/real` | Files, gRPC, HTTP | `node.go` |
| `internal/bugs` | The eight switches | `bugs.go` |
| `cmd/quorum` | The command line | |
| `test` | Tests of the whole system | |

Other documents: [DESIGN.md](DESIGN.md) has every decision with its reason,
[BENCHMARKS.md](BENCHMARKS.md) all measurements, [OPERATIONS.md](OPERATIONS.md)
how to run it, and [notes/](notes) more depth per topic, with interview
questions.

**The most important rule of the code:** look at the function `persist` in
`internal/driver/driver.go`. It saves everything first. Only `finish`, which runs
after the sync, sends messages and answers clients.

## 13. Try it yourself

You need Go 1.25. Docker is only needed for the last part.

```sh
go build -o bin/quorum ./cmd/quorum

# One simulated run, and the first 40 events of it
./bin/quorum sim --seed 1
./bin/quorum sim --seed 1 --steps 40 --trace

# 10,000 different runs
./bin/quorum sweep --seeds 10000

# Switch on a bug, find a failing seed, and make it small
./bin/quorum sweep --seeds 100 --bug local-reads
./bin/quorum shrink --seed 81 --bug local-reads --trace

# Five real nodes
docker compose up --build --detach --wait
curl localhost:18001/status              # look for "leader"
curl -X PUT localhost:18001/kv/city -d Pune   # use 1800<leader>
curl localhost:18001/kv/city
docker compose kill node1                # kill the leader, then ask another node
docker compose down --volumes            # stop, and delete the data
```

A good exercise: open `internal/raft/replication.go`, break a rule, and run
`go run ./cmd/quorum sweep`. See how long your bug survives.

## 14. What it cannot do

- You cannot add or remove members while it runs.
- There is no encryption and no login. Use it only in a private network.
- All data must fit into memory.
- It trusts the disk. If a disk silently changes old data, Quorum may lose it.
- A passing simulation is not a proof. It means: in this many different runs,
  no rule was broken.

It is a learning and portfolio project. For data that matters, use etcd or
another system with years of production use.

## 15. How to talk about it in an interview

**In thirty seconds:** "I built a replicated key-value store with Raft, from the
paper, without a library. Then I built a deterministic simulator that runs the
same code with a fake clock, network and disk. One seed decides everything, so
each failure can be replayed. To show that it finds bugs, I planted eight of
them, and each is found within 1,000 seeds. A shrinker cuts a failing run down
to the few events that matter."

**Questions you should expect:**

1. *Why not goroutines for the nodes?* The Go scheduler would decide the order,
   and the same seed would give different runs.
2. *How is a write lost-proof?* It is synced on a majority before the client
   hears "ok", and only nodes that have it can win an election.
3. *What was the hardest bug?* A follower could fall behind and never catch up,
   although no data was wrong. 100,000 seeds had passed, because no check asked
   whether every node catches up. Once there was such a check, one seed in
   20,000 showed it. A simulator finds only what its checks look for.
   [Note 05](notes/05-snapshots-and-shrinking.md#two-bugs-that-100000-seeds-did-not-show)
   tells the story.
4. *What limits the speed?* The disk sync. Each write waits for one on the leader
   and one on a follower.
5. *What would you do next?* See [IDEAS.md](IDEAS.md). First, let the leader
   write to its disk while the followers write to theirs.

Each file in [notes/](notes) has five more questions with answers.
