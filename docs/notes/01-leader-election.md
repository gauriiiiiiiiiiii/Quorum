# Milestone 1: leader election and the first simulator

Section and figure numbers refer to "In Search of an Understandable Consensus
Algorithm" (Ongaro and Ousterhout, extended version).

## Concepts

**Why a leader at all (section 5).** Raft makes agreement simple by electing
one node that decides the order of everything. The hard part becomes electing
exactly one, even when messages are lost and nodes cannot see each other.

**Terms (5.1).** Time is divided into numbered terms. A term has at most one
leader, and may have none. Every message carries its sender's term. A node
that sees a higher term adopts it and becomes a follower. A node that gets a
request from a lower term refuses and replies with its own term, so the sender
learns it is out of date. Terms are how nodes spot old leaders without
comparing clocks.

**Election (5.2).** A follower that hears nothing for a while assumes the
leader is gone. It raises the term, votes for itself and asks the others for
votes. A majority wins.

**Why at most one leader per term.** Two facts are enough: any two majorities
of the same cluster share at least one node, and a node votes once per term.
Two winners would need that shared node to have voted twice.

**Why timeouts are random (5.2).** If all nodes timed out together, they would
all vote for themselves and nobody would win. Random timeouts make it likely
that one node stands first and wins before the others wake up. Randomness here
affects only *how soon* a leader appears, never *whether it is safe*.

**The election restriction (5.4.1).** A node refuses to vote for a candidate
whose log is behind its own. All logs are empty for now, so this rule starts
to matter in milestone 2.

**Deterministic simulation.** A normal program's behaviour depends on the
clock, the network and the thread scheduler. Here the simulator supplies all
three from one seed. Running the seed again repeats the run exactly, so a bug
seen once can be studied as often as needed.

## How a run works

1. `GeneratePlan` turns the seed into a plan: cluster size, delays, and when
   each partition or message-loss window starts and ends.
2. `Run` puts the first ticks and the faults into a queue ordered by virtual
   time, with an insertion number to break ties.
3. The loop pops one event, gives it to one node, and turns the messages that
   node wants to send into later events.
4. After each event it adds the event and the new state to a hash and runs the
   checks.
5. Faults stop at 10 s. By 18 s all nodes must agree on a leader and keep it
   until 20 s.

Nobody waits for real time, so 20 simulated seconds take a few milliseconds.

## Design choices

| Choice | Why | Alternative |
|---|---|---|
| Node is a pure state machine that returns a `Ready` | The caller controls every interleaving, so runs repeat exactly | A goroutine per node: the Go scheduler would pick the order |
| Faults are planned before the run | A plan is data, so the shrinker can delete parts of it | Deciding faults during the run: nothing to delete |
| One random stream per component, derived by name | An extra draw in one place does not disturb the rest | One shared generator: any change reshuffles everything |
| Each message always uses two random draws (delay and loss) | Removing a drop fault does not shift later delays | Draw for loss only when a drop fault is active |
| Votes are checked by messages sent, not by the `votedFor` field | A vote lost in a crash before being sent never counted | Reading the field: false alarms once crashes exist |
| Election timer resets only on granting a vote or hearing the leader | A candidate that cannot win must not hold others back | Reset on any message |
| A deposed leader waits a full timeout | It should not stand again at once | Keep the old timer value |

## What the simulator caught

The planted bug `reset-vote-same-term` clears `votedFor` whenever a node enters
follower state, even if the term is the same. The end of the trace for seed 9
(`quorum sim --seed 9 --bug reset-vote-same-term --trace`), shortened:

```
5.088599s  n1  recv AppendEntries from n4, term 5   vote n4->none, leader none->n4
5.089149s  n1  recv RequestVote from n3, term 5     vote none->n3
one-vote-per-term: n1 voted for both n4 and n3 in term 5
```

n1 voted for n4 and n4 won. Its heartbeat made n1 forget that vote. A delayed
vote request from n3, for the same term, then got a second vote.

The checks were also tested by breaking the code on purpose. Allowing a win
without a majority triggered `one-leader-per-term` on seed 1. Removing the
random part of the timeout triggered `stable-leader`, first on seed 94.

## Interview questions

**1. Why can't two leaders exist in the same term?**
Each needs votes from a majority. Two majorities share a node, and a node
votes once per term, so that node cannot have voted for both.

**2. Can two nodes believe they are leader at the same moment?**
Yes, in different terms. A leader cut off by a partition does not know it was
replaced. It is harmless for writes because it cannot reach a majority. It is a
problem for reads, which is why milestone 3 adds ReadIndex.

**3. Why must `votedFor` survive a restart?**
Otherwise a node could vote, crash, forget, and vote again in the same term.
Two candidates could then both get a majority.

**4. How do you know the simulation is deterministic?**
Every event and resulting state goes into a SHA-256 hash. A test runs 1,000
seeds twice and compares hashes. Another test scans the source for goroutines,
the real clock, and global randomness. Go also randomizes map iteration on
every loop, so order that depends on a map tends to show up as a hash mismatch.

**5. A seed passes. What does that prove?**
Only that this one schedule broke none of the checks. Simulation finds bugs, it
does not prove their absence. Planted bugs show that the checks work and that
the schedules reach interesting states.
