# Milestone 5: snapshots and shrinking

Section and figure numbers refer to the extended Raft paper.

## Concepts

**Why snapshots (section 7).** The log would grow for ever, and a restart would
replay all of it. So each node sometimes saves its whole store and drops the
log entries that led to it.

**What a snapshot holds.** The data, the client sessions, and the index and
term of the last entry it covers. The index and term are needed for the check
on the next `AppendEntries`.

**InstallSnapshot (Figure 13).** A follower may be so far behind that the
leader no longer has the entries it needs. The leader then sends its snapshot in
chunks of 256 KiB, the next one after each answer. When the follower has all of
them, it replaces its store.

**Order of writes.** The snapshot file is replaced first, then the log file. If
a crash comes between the two, the node finds a new snapshot and an old log,
and it can tell from the index and term whether the log still fits. In the
other order, it could find a short log without the snapshot that explains it.
Each file is replaced as a whole: write a temporary file, sync it, rename it.

**Shrinking.** A failing seed has around a hundred faults and operations. Most
have nothing to do with the bug. The shrinker removes half of them and runs
again. If the same check still fails, the half was not needed. It goes on with
quarters, and so on down to single items. This is a simple form of delta
debugging (Zeller and Hildebrandt).

## Two bugs that 100,000 seeds did not show

Neither made any data wrong. In both, a follower stayed behind for ever.

1. **A snapshot in one piece.** It went out as a single message, and the
   heartbeats waited behind it. Over a link of 100 Mbit/s a snapshot of 10 MB
   takes about a second, but a follower waits only 300 to 580 ms. It stood for
   election, the leader stepped down, and the next leader started again. After a
   minute the term had gone from 1 to 145. On localhost everything is fast, and
   the simulator gives every message the same delay whatever its size, so
   neither could show it. A test with a slowed-down connection did.
2. **An answer mistaken for an old one.** A follower that refuses entries names
   the start of its whole conflicting term. That can lie before an entry that the
   leader knows to match. The leader took such answers for old messages and
   ignored them, until another node became leader.

While fixing the first, we broke the new code on purpose: a lost chunk was never
sent again. All 1,000 seeds passed. The reason was a missing check: nobody asked whether
every node catches up. With the check `catch-up`, that mistake failed 29 of 1,000
seeds, and seed 18815 failed on the code *without* a planted mistake. That was
the second bug.

**The lesson:** a simulator finds only what its checks look for, in a world as
rich as its model.

## Why shrinking worked badly at first

The first version hardly removed anything. Two reasons, both worth knowing:

1. **Shared luck.** Each network link took its random numbers from a stream.
   Removing one message shifted all later numbers, so the rest of the run
   became a different run. Now each choice depends on the virtual time instead.
2. **Relative times.** An operation started "200 ms after the previous one".
   Removing one moved all the others. Now each has its own start time.

## Design choices

| Choice | Why | Alternative |
|---|---|---|
| The whole store is encoded at once | Simple, and safe because nothing else runs meanwhile | Copy-on-write or incremental snapshots: needed for large stores |
| A few entries are kept after a snapshot | A slightly slow follower does not need a whole snapshot | Drop everything |
| One chunk at a time. Without an answer, the leader repeats it after 5 heartbeats | Simple, and a lost chunk costs only that chunk | Several at once: faster over long distances |
| A follower drops its chunks when the term changes | Two leaders may encode the same store differently | Continue with the chunks of the next leader |
| The shrinker demands that the *same* check fails | Otherwise it may wander to another bug | Any failure counts |
| A shrunk run is saved as a file with its plan | It no longer follows from the seed alone | Print only the seed |

## Results

Faults and operations shrink a lot, for example from 134 to 8. The number of
events until the failure shrinks less, and for two of the eight bugs it even
grew. That is expected: the shrinker minimizes causes, not time. Sometimes the
simplest set of causes takes longer to lead to the failure. All numbers are in
[BENCHMARKS.md](../BENCHMARKS.md).

## Interview questions

**1. Why can each node take snapshots on its own?**
A snapshot only covers committed entries. Those are final and the same
everywhere, so no agreement is needed.

**2. A follower receives a snapshot that covers less than it already has. What
then?**
It ignores it and tells the leader how far it is. This happens when a message
is delayed.

**3. What breaks if the snapshot leaves out the client sessions?**
A node restored from it would apply a retried write a second time.

**4. Why does a shrunk run need a file? Isn't the seed enough?**
The seed generates the full plan. After parts have been removed, the plan has
to be stored.

**5. Is the shrunk run the smallest possible?**
No. No *single* item can be removed from it, but a smaller combination may
exist. Finding the true minimum could take an exponential number of runs.
