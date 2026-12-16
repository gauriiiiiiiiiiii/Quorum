# Ideas, not commitments

- Profile parallel sweeps. Ten workers are only 2 to 3 times faster than one.
  First suspect, unconfirmed: `container/heap` allocates on every push, which
  keeps the garbage collector busy.
- Let node clocks run at slightly different speeds in the simulator.
- PreVote, so that a node returning from a partition does not depose a healthy
  leader.
