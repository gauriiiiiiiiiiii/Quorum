# Running Quorum

## Before you start

- There is **no TLS and no login**. Both ports must be reachable only from
  machines you trust.
- Use 3 or 5 nodes on separate machines. An even number adds cost but no safety.
- The list of members is fixed. All nodes must get the same `--peers`.
- All data is kept in memory. Keep it below about 50 MB with the default
  settings. While a node saves a snapshot of everything it does nothing else, and
  if that takes longer than an election timeout (300 ms), the leader changes.
  With a larger `--tick` there is room for more. Measured times are in
  [BENCHMARKS.md](BENCHMARKS.md#snapshots).

## Docker, on one machine

```sh
docker compose up --build --detach --wait   # nodes answer on ports 18001 to 18005
docker compose logs --follow
docker compose down                         # keeps the data
docker compose down --volumes               # deletes the data
```

Everything is on one machine, so this protects against a crashed process, not
against a lost machine.

## Three machines

Build the binary with `CGO_ENABLED=0 go build -o quorum ./cmd/quorum` and copy
it to each machine. On machine 1:

```sh
quorum node --id 1 --data /var/lib/quorum --listen :7000 --http :8000 \
  --peers 1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.3:7000
```

Only `--id` differs on the other two. A systemd unit:

```ini
[Unit]
Description=Quorum node
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/quorum node --id 1 --data /var/lib/quorum --listen :7000 --http :8000 --peers 1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.3:7000
DynamicUser=yes
StateDirectory=quorum
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
```

This unit was tested with three Debian 12 containers that run systemd, each with
its own address: start, `kill -9`, stop, and a restart of all three. It has not
been tested on separate physical machines.

## Settings

| Flag | Default | Meaning |
|---|---|---|
| `--tick` | 20 ms | Heartbeat every 5 ticks, election after 15 to 29 ticks without one. Raise it if the network is slow or leaders change for no reason |
| `--snapshot-every` | 10000 | Changes between two snapshots |
| `--keep-entries` | 1000 | Log entries to keep for followers that are a little behind |

## Watching it

| | |
|---|---|
| `GET /healthz` | 200 if the node knows a leader, else 503. `quorum health` does the same for containers |
| `GET /status` | Role, term, leader, last and committed index |
| Logs | JSON on stderr: changes of role or leader, connections lost and found |

Signs of trouble: the term keeps rising (elections fail or leaders change
often), or one node's `commit` stays behind the others.

## Clients

| Request | Meaning |
|---|---|
| `GET /kv/{key}` | 200 with the value, or 404 |
| `PUT /kv/{key}` | The body is the value |
| `DELETE /kv/{key}` | `"ok": false` if there was no such key |
| `POST /cas/{key}` | Body `{"expect": "old", "value": "new"}`. Writes only if the current value is `expect`. Without `expect`, or with `null`, only if the key does not exist. `"ok": false` and the current value if it did not write |

- Keys and values are UTF-8, up to 1 KiB and 1 MiB. Other input gets **400** or
  **413**, and so does a CAS body with a missing `value` or an unknown field.
  Escape special characters in a key: `a/b` is `/kv/a%2Fb`, and the key `..` is
  `/kv/%2E%2E`.
- Send requests to any node. A node that does not lead answers **421** with
  `"leader": N`. Ask that node instead.
- **503** and **504** mean that nobody knows whether the write happened. To
  repeat it safely, send the headers `Quorum-Client` (a number that belongs to
  this client alone) and `Quorum-Seq` (one higher for each new write, the same
  for a repeat).
- Without these headers a repeated write may be applied twice.

`internal/real/client.go` does all of this in Go.

## Restarts and upgrades

Stop and start one node at a time. Wait until `/healthz` is 200 and
`commit` in `/status` has caught up with the leader before you go on. A node may be stopped in any way, `kill -9`
included: whatever it has promised is on its disk.

## When a disk is lost or damaged

**Never start a node with an empty data directory under an ID that was used
before.** It has forgotten its votes and the data it confirmed. In the worst case
it helps to elect a leader that lacks confirmed writes.

Let the cluster run without that node. It stays available as long as a majority
is left. To get back to full strength, set up a new cluster and copy the data
over HTTP. Replacing a member is not supported.

If a node stops with `disk: cannot continue safely`, check the disk first. Then
start the node again with its existing data.

## Backup

1. Compare `commit` in `/status` of a follower and the leader. A follower that
   is behind gives you an older backup.
2. Stop that follower, copy its data directory, and start it again. The other
   nodes continue meanwhile.

To restore, start a new cluster with the same IDs, and give every node a copy of
this *same* directory first. Never mix directories from different times.

Rolling restart, backup and restore were tried as described, with three local
processes.
