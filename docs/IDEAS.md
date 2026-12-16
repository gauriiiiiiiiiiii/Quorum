# Ideas, not commitments

**Faster**

- Let the leader sync its own log while the followers sync theirs (thesis
  10.2.1). Today a write waits for one after the other. This is probably the
  biggest gain for write latency.
- Take snapshots in the background. Today the node waits while it writes one.
- Leader leases for reads without a round of messages. They need an assumption
  about clocks.

**More complete**

- Membership changes (section 6), so that a lost node can be replaced.
- PreVote, so that a node returning from a partition does not depose a healthy
  leader.
- Remove old client sessions, in a way that all nodes do at the same log entry.
- Tell damage in the middle of the log apart from a torn write at the end.
- TLS between nodes and for clients.

**Better testing**

- Let node clocks run at slightly different speeds in the simulator.
- Damage synced bytes in the simulated disk, and check that nodes notice.
- Measure which situations the seeds reach, and prefer plans that reach new ones.
- Run etcd-io/raft in the same simulator and compare.
