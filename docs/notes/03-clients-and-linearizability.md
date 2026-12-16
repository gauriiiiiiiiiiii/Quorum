# Milestone 3: clients, reads and linearizability

Section numbers refer to the extended Raft paper; "thesis" is Ongaro's
dissertation.

## Concepts

**Linearizability.** Every operation looks as if it happened at one single
moment between the call and the answer. In practice: once a write has been
answered, every later read sees it. A user cannot tell the cluster from a
single machine.

**The retry problem (section 8).** A client sends a write and gets no answer.
Was it lost, or only the answer? It must ask again, but a compare-and-swap that
runs twice gives a wrong result. So each client numbers its writes. The store
remembers each client's last number and result, and answers a repeated number
from memory. This table is a *session*. It is part of the replicated state, so
every node has the same one.

**The stale leader problem (section 8).** A leader that has been cut off does
not know that others have elected a new one. If it answered reads from memory,
it could return old data.

**ReadIndex (thesis 6.4).** To read safely without writing to the log:

1. The leader must have committed an entry of its own term. Before that, it
   does not know which old entries are committed.
2. It notes its commit index and asks all nodes, "am I still the leader?"
3. Once a majority has said yes, no newer leader existed when the read began.
4. It waits until it has applied everything up to the noted index, and answers.

**Checking a history.** The simulated clients note when each call began and
ended and what it returned. Porcupine then searches for an order of the
operations that explains all results. If there is none, the history is not
linearizable. Keys do not affect each other, so each key is checked alone,
which keeps the search fast.

**Operations without an answer.** They may take effect at any later time, or
never. They enter the search with an end time of "infinity".

## How it works here

Each heartbeat round has a number, and answers repeat it. A read that started
with round 7 needs a majority of answers to round 7 or later. Counting an
earlier answer would be a mistake: it proves leadership at a time before the
read began.

The client logic is in `internal/workload`. It knows nothing about time or
sockets, so the simulator and the real HTTP client use the same code.

## Design choices

| Choice | Why | Alternative |
|---|---|---|
| ReadIndex | No disk write per read, and no trust in clocks | Put reads in the log: simple but slower. Leases: faster, but wrong if clocks drift |
| Reads that arrive together share one round | Fewer messages | A round per read |
| A leader steps down if it hears from no majority for an election timeout (thesis 6.2) | Waiting clients learn quickly that they must go elsewhere | Let them wait for their timeout |
| Three answers: done, not leader, outcome unknown | A client must know whether a retry needs the same number | One "error" for all |
| The model in the checker is written apart from the store | A mistake in one is noticed by the other | Reuse the store |
| Every written value is unique | A read shows exactly which write it saw | Small random numbers |

## What the simulator caught

`local-reads` skips step 2 and 3 above. [This example](../examples/stale-read.md) walks through a shrunk run:
a client's write is confirmed, the leader crashes, and the next leader answers
"no such key" because it does not know yet that the entry is committed.

The same bug also taught a lesson about real tests. The first Docker chaos test
did not notice it: with the bug planted, all 19,119 operations still looked
correct. All clients were waiting at the old leader, so nobody wrote at the new one, and no read could
turn out to be old. Two changes fixed the test: half of the clients now start
every operation at a random node, and the leader's process is sometimes frozen
and woken up again. **A test that has never failed has not shown that it can.**

## Interview questions

**1. Why can't a leader just read from its own memory?**
It may have been replaced without knowing. Another leader may already have
confirmed newer writes.

**2. Why must a new leader commit something before it serves reads?**
It has all committed entries, but it does not know how many of its entries are
committed. Committing one of its own settles that for everything before it.

**3. How does a retried write not run twice?**
It has the same client ID and number. The store sees that the number was
already applied and returns the saved result.

**4. Why must the session table be in the snapshot?**
A node restored from a snapshot would otherwise forget which writes it has seen
and apply a retry again. The nodes would then have different data. This is the
planted bug `forget-sessions`.

**5. What is the difference between linearizable and serializable?**
Linearizable is about single operations and real time: later reads see earlier
writes. Serializable is about transactions with many operations: some serial
order must exist, but it need not match real time.
