# Milestone 4: the full fault model and replay

## Concepts

**Faults are data.** Before a run starts, the seed is turned into a plan: a
list like "partition nodes 1 and 2 from 1.28 s to 3.05 s". The run only carries
the plan out. This makes it possible to print a plan, save it, and later remove
parts of it.

**What can go wrong:**

| Fault | What it imitates |
|---|---|
| `partition` | A broken switch; two groups cannot talk |
| `drop`, `duplicate`, `delay-spike` | A bad network; unequal delays also change the order of messages |
| `slow-disk` | A disk that stalls |
| `crash` | Loss of power on a given node, or on whoever leads |
| `crash-on-sync` | Loss of power in the middle of a disk write |
| `leader-churn` | Every new leader dies soon after its election |

In half of the plans a crash may also leave part of an unfinished write on disk
(a *torn write*).

**Buggify.** A few places in the real code ask the simulator whether to take a
rare but legal path, for example "apply this later" or "take a snapshot now".
Unlucky timing then happens often instead of once a year. The idea comes from
FoundationDB. On a real server the answer is always no.

**Safety and liveness (paper 5.4 and 5.6).** Safety: nothing wrong ever
happens. Liveness: something good happens in the end. Safety is checked after
every event. Liveness can only be demanded once the trouble is over, so each
run has 10 seconds of chaos and then 10 seconds of calm. Within 8 seconds of
calm there must be a stable leader, and every client must have its answer.

**Determinism.** Same seed, same run, down to every event. All events go into a
SHA-256 hash, so two runs are easily compared.

## What makes Go code deterministic

- One thread. The packages used by the simulator have no `go` statement and no
  `select`; a test reads their source code to make sure.
- No real clock and no global randomness in them, checked by the same test.
- Events are ordered by time and then by creation number, so there are no ties.
- Map iteration order is random in Go, so keys are sorted wherever the order
  could matter.

## Design choices

| Choice | Why | Alternative |
|---|---|---|
| Random choices depend on seed, component and virtual time | Removing one event leaves the luck of the others unchanged, which makes shrinking work | A stream per component: one draw less shifts all later ones |
| General faults only, none made for a certain bug | The result says something about unknown bugs | A script per planted bug |
| Check what was promised (messages, data on disk), not memory | Memory can legally go back after a crash | Read the fields after each step: false alarms |
| Fingerprints of the log that include all earlier entries | One comparison covers the whole history | Compare logs entry by entry |

## Interview questions

**1. What is deterministic simulation testing?**
The whole system runs in one thread, and time, network, disk and randomness
come from a simulator. One number decides everything, so a failure can be
repeated exactly.

**2. How is it different from chaos testing?**
Chaos testing disturbs a real system. It includes the real kernel and network,
but it is slow and a failure is hard to repeat. The simulator is fast and
repeatable, but only as good as its model. This project does both.

**3. How do you know the simulator finds bugs?**
Eight bugs are planted behind flags. Each must be caught within 1,000 ordinary
seeds. The tests check this on every run.

**4. Why a calm phase?**
Without one, "the cluster made no progress" proves nothing: perhaps the faults
made progress impossible. After the faults stop, there is no excuse.

**5. What does the simulator not test?**
The kernel, the gRPC library, the HTTP layer, and disks that lie. The Docker
chaos test covers some of that, with far fewer cases.
