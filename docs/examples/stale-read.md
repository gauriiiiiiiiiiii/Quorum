# A real bug, step by step

`local-reads` is a bug that people really write: the leader answers reads from
its own memory without checking that its knowledge is up to date. Seed 81 finds
it. The shrinker needs 60 runs to cut it down:

```
$ quorum shrink --seed 81 --bug local-reads
linearizability: no order of the 2 operations on key "k1" explains their results

                               before    after
faults + client operations        134        8
events until failure             8921     1575
trace lines                      2514      265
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

Run it yourself from the root of the repository:

```sh
go run ./cmd/quorum sim --replay docs/examples/stale-read.json --trace
```
