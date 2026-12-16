# Milestone 2: log replication, storage and crashes

Section and figure numbers refer to the extended Raft paper.

## Concepts

**The log (5.3).** Every write becomes an entry in the leader's log. An entry
has an index (its place) and a term (when it was made). If all nodes apply the
same entries in the same order, they all end up with the same data. Raft's
whole job is to make the logs equal.

**Copying entries (5.3).** The leader sends `AppendEntries`. The message also
names the entry just before the new ones: its index and its term. A follower
that does not have exactly that entry refuses. The leader then goes back and
tries from an earlier place until the logs meet.

**Log Matching (5.3).** Because of that check, two logs that hold the same
index and term are equal up to that point. This is proof by induction: each
accepted message extends a part that was already equal.

**Committed (5.3).** An entry is committed once a majority has stored it and it
belongs to the leader's current term. Only then may it be applied and answered.

**Why "current term" matters (5.4.2, Figure 8).** An old entry can sit on a
majority and still be overwritten by a later leader whose last entry has a
higher term. Once an entry of the *current* term is on a majority, no such
leader can be elected any more. So a leader commits old entries only together
with one of its own.

**Why committed entries survive elections (5.4.1).** A committed entry is on a
majority. A winner needs votes from a majority. At least one voter has the
entry, and it refuses any candidate whose log is behind.

**What must be on disk (Figure 2).** The term, the vote and the log. They must
be there *before* a message that depends on them goes out. A vote is a promise,
and a node that forgets its promises after a crash can make two.

## How it works here

1. `raft` is a pure state machine. Each input returns a `Ready`: what to save,
   what to send, what is committed.
2. `driver` writes the `Ready` to disk and starts a sync. Nothing is sent
   before the sync is done.
3. `wal` frames every record as length, checksum, payload. A half-written
   record at the end fails its checksum and is dropped.
4. On every start the node loads its files and writes the log afresh. That
   removes a damaged tail, and makes sure that what was read is really stored
   and not just in the operating system's cache.
5. While a sync runs, new inputs wait. They are then handled as one batch that
   shares the next sync. This is called group commit.

In the simulator the disk is a model: a synced part and an unsynced part. A
crash removes the unsynced part, or leaves a random piece of it.

## Design choices

| Choice | Why | Alternative |
|---|---|---|
| A new leader adds an empty entry of its own term | Old entries get committed even if no client writes; reads need it too | Wait for the next write |
| A refusal says where to resume (end of 5.3) | Skips a whole term at once | One step back per round trip: slow after a long absence |
| The leader sends new entries without waiting for earlier answers | A follower's delay does not limit throughput | One message at a time |
| The log is cut only at a real conflict | A delayed old message must not remove newer entries | Always cut after the new entries |
| The node handles nothing while it syncs | Easy to reason about, the same as a simple blocking server | Let the leader write to disk in parallel with sending (see IDEAS) |
| All index arithmetic is in `log.go` | Off-by-one mistakes have one place to hide | Offsets spread over the code |
| A write error on a real disk stops the process | After a failed `fsync` the kernel may have dropped the data | Retry and hope |

## What the simulator caught

Five planted bugs belong here. [BENCHMARKS.md](../BENCHMARKS.md) has the
numbers. The most interesting is `commit-old-term`, the Figure 8 mistake. Only
2 of 1,000 seeds catch it, because several leaders have to crash at the right
moments. Two faults make it reachable at all: a limit on entries per message,
and a fault that crashes every new leader shortly after it is elected.

The checker itself was wrong twice. Both times it raised a false alarm on
correct code: it looked at a snapshot and the entries after it in the wrong
order, and it missed a commit that was followed by a snapshot and a crash. Both
cases are now unit tests. A checker is code, and it needs tests like any other.

## Interview questions

**1. Why can't a leader commit an old entry by counting copies?**
A later leader with a higher last term may not have that entry and can still
win an election. It would then overwrite it (Figure 8). An entry of the current
term on a majority rules that out.

**2. A follower has entries that the leader does not. What happens?**
They were never committed, or the leader would have them. The leader finds the
last place where both logs agree, and the follower replaces everything after it.

**3. Why save before sending?**
The message is a promise. If a node says "stored" and then loses it in a crash,
the leader may have counted it for a majority that no longer exists.

**4. What if the power fails in the middle of a write?**
The last record is short or its checksum is wrong. Replay stops there. Nothing
was promised on the basis of that record, because its sync never finished.

**5. Does the leader wait for all followers?**
No, only for a majority, counting itself. A slow or dead minority does not slow
down writes. It catches up later.
