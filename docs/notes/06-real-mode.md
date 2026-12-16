# Milestone 6: the real server

## Concepts

**Same code, different surroundings.** `raft`, `kv`, `wal` and `driver` are the
packages that the simulator tests. The real server runs them unchanged. Only
`internal/real` is new: files, gRPC and HTTP. It is the only package with
goroutines and a real clock.

**One loop owns the node.** A single goroutine takes ticks, messages and client
requests from a channel and gives them to the driver. Nothing else touches the
Raft state, so it needs no locks.

**Group commit.** A disk sync takes milliseconds, and everything else takes
microseconds. So the loop takes all inputs that are waiting and stores them
with one sync. With more clients, more writes share each sync. That is why 256
clients get far more throughput than 32 at almost the same latency.

**Durable files.** `fsync` on the file stores its contents. After a rename, the
*directory* needs an `fsync` too, or the new name may be lost.

**Failing fsync.** If `fsync` reports an error, the kernel may already have
thrown the data away, and the next call may report success. The only safe
reaction is to stop. The process panics, and after a restart it reads what is
really there.

## How messages travel

Each node opens one gRPC stream to every other node and only sends on it.
Answers come back on the other node's own stream. Raft does not need request
and response to belong together, and it tolerates lost messages. So a full
queue drops messages instead of blocking the loop.

## The HTTP interface

| Request | Meaning |
|---|---|
| `GET /kv/{key}` | Read; 404 if absent |
| `PUT /kv/{key}` | Write the body |
| `DELETE /kv/{key}` | Remove |
| `POST /cas/{key}` | Body `{"expect": "old", "value": "new"}`; `null` means "must not exist" |

A node that does not lead answers 421 and names the leader. 503 and 504 mean
that the outcome is unknown. A client that sends `Quorum-Client` and
`Quorum-Seq` can repeat the request safely.

## Testing the real thing

- `TestRealClusterUnderRestarts`: five nodes in one process, with real files
  and connections, while nodes stop and restart.
- `TestDockerChaos`: five containers with Toxiproxy on every directed link.
  Eight kinds of trouble take turns: leader cut off, leader frozen, leader
  killed, two nodes separated, leader muted in one direction, slow links,
  connections reset, two nodes killed.

Both record what the clients see and check it with Porcupine.

The Docker test was also run with planted bugs. It caught `local-reads`, but not
`forget-sessions` or `vote-before-persist`. The last one needs a power cut:
`kill -9` ends the process, but the operating system still writes its data.

## Design choices

| Choice | Why | Alternative |
|---|---|---|
| gRPC streams | Well known, with flow control and keepalive | Hand-written framing over TCP: no dependency, but more code to get wrong |
| HTTP and JSON for clients | Works with `curl` | gRPC for clients as well |
| Followers refuse and name the leader | Simple, and no hidden extra hop | Forward the request |
| An image with one static binary and no root user | Small, with little to attack | A full Linux base image |
| One proxy per direction | Links can fail in one direction only | One proxy per node |

## Interview questions

**1. Why does a single goroutine own the Raft state?**
The order of inputs is then clear, there are no data races, and it behaves like
the simulator, which also feeds in one batch at a time.

**2. What limits write throughput?**
The disk sync. A write waits for one on the leader and one on a follower, and
often for a sync that is already running. Group commit shares the cost.

**3. A node's disk is lost. Can it rejoin with an empty one?**
Not safely under the same ID. It has forgotten its votes and the entries it
confirmed, so it could help to elect a leader without committed data. It would
have to join as a new member, and this project does not support changing the
members.

**4. What happens to clients when the leader dies?**
Their requests fail or time out. They try other nodes until one names the new
leader, and repeat the write with the same number. BENCHMARKS.md has the
measured time.

**5. Why both a simulator and a Docker test?**
The simulator covers many rare orders of events, but with a model of disk and
network. The Docker test uses real ones, but covers few orders and cannot be
repeated exactly.
