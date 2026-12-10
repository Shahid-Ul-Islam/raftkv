# raftkv

A distributed key-value store built on the Raft consensus algorithm, written
in Go using only the standard library. It follows the extended Raft paper,
*In Search of an Understandable Consensus Algorithm* (Ongaro and Ousterhout).

- Leader election with randomized timeouts
- Log replication with the consistency check and fast log backtracking
- Leaders commit only entries from their own term by counting replicas (Figure 8)
- Persistent state (`currentTerm`, `votedFor`, log) fsynced before any
  reply that depends on it, with crash recovery
- A key-value store (get/put/delete) whose operations all go through the
  log. Retried requests apply at most once.
- An HTTP API on each node; followers redirect clients to the leader
- CLIs to run a local cluster and to talk to it

Requires Go 1.22 or later.

## Quick start

```sh
go build -o bin/ ./cmd/...           # builds bin/raftkv and bin/raftkvd

bin/raftkv cluster start -n 3        # 3 nodes: raft 7001-7003, http 8001-8003
```

`cluster start` runs in the foreground. Each node writes its data to
`./raftkv-data/nN/` and its log to `./raftkv-data/nN.log`. While it runs it
reads commands from stdin:

```
status          process state of each node
kill n2         SIGKILL node n2 (a crash)
stop n2         SIGTERM node n2 (clean shutdown)
restart n2      start n2 again from its data directory
quit            stop everything (Ctrl-C does the same)
```

Use `-n 5` for five nodes. `-data`, `-raft-port` and `-http-port` change
the defaults.

In another terminal:

```sh
bin/raftkv put greeting "hello world"
bin/raftkv get greeting               # hello world
bin/raftkv delete greeting
echo -n big-value | bin/raftkv put k -   # value from stdin
bin/raftkv status
```

```
ADDR            ID  ROLE      TERM  LEADER  COMMIT  APPLIED  LAST  KEYS
127.0.0.1:8001  n1  follower  2     n2      41      41       41    17
127.0.0.1:8002  n2  leader    2     n2      41      41       41    17
127.0.0.1:8003  n3  follower  2     n2      41      41       41    17
```

To try a failover, find the leader with `raftkv status` and type
`kill <id>` in the cluster terminal. Keep using the client: a new leader
takes over in well under a second. Then type `restart <id>`.

The client CLI talks to `127.0.0.1:8001-8003` by default. Set `-addrs` or
`RAFTKV_ADDRS` to change that.

### Running nodes by hand

```sh
bin/raftkvd -id n1 \
  -raft-addrs n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003 \
  -http-addrs n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003 \
  -data ./raftkv-data/n1
```

Run the same command with `-id n2` and `-id n3`, each with its own data
directory. Other flags: `-log-format json`, `-log-level debug`,
`-status-interval 5s`, `-tick 10ms`.

Logs are structured (`log/slog`). Every Raft event carries `node`, `term`,
`role` and `commit`, and a periodic `status` line reports applied index,
keys and apply backlog:

```
level=INFO msg="became leader" node=n2 term=2 role=leader commit=3 last_index=3
level=INFO msg=status node=n2 term=2 role=leader leader=n2 commit=41 applied=41 last_index=41 keys=17 apply_backlog=0
```

## HTTP API

| Request | Response |
|---|---|
| `GET /kv/{key}` | `200` with the value, or `404` |
| `PUT /kv/{key}` (body = value, max 1 MiB) | `204` |
| `DELETE /kv/{key}` | `204` |
| `GET /status` | JSON: id, term, role, leader, commit, applied, last index, keys, apply backlog |

PUT and DELETE need two headers. `Raftkv-Client` is a client ID that the
client chooses. `Raftkv-Seq` is a number starting at 1, one higher for each
new request. A client has at most one request in flight. When it retries,
it reuses the same number, and the server returns the first result rather
than applying the request again. A number lower than the client's latest
gets `409`. GET may send the headers but does not need them.

Responses with special meaning:

- `307` comes from a node that is not the leader. `Location` points at the
  leader and `Raftkv-Leader` names it. The client should repeat the request
  there.
- `503` means retry with the same sequence number. Causes: no leader is
  known, the proposal was overwritten after a leadership change, or it timed
  out (3s). After a timeout the outcome is unknown, but deduplication makes
  the retry safe.

`kv.Client` (and the CLI) does all of this: it follows redirects,
remembers the leader, and retries until its context expires.

Reads go through the Raft log just like writes, so they are linearizable.

## Design

```
raft/                 Core: deterministic Raft state machine (logical ticks, no I/O)
                      Node: runs a Core with a ticker, a Transport and an apply queue
storage/              durable Storage: state file + checksummed append-only log
transport/tcp/        TCP Transport (gob over one long-lived connection per peer)
transport/memnet/     in-memory Transport with loss, delay, reordering, isolation
kv/                   state machine, HTTP server, client
cmd/raftkvd/          one node
cmd/raftkv/           client CLI and local cluster launcher
internal/sim/         deterministic cluster simulator with invariant checks
internal/testcluster/ whole clusters inside one test process
internal/storagetest/ conformance suite for Storage implementations
test/                 load test and process-level (SIGKILL) integration tests
```

**Raft core.** `raft.Core` is a single-threaded state machine. Time moves
only when `Tick` is called, and messages arrive only through `Step`. All
network traffic is asynchronous message passing, so replies are messages too
and can be lost or reordered like anything else. Every public method writes
changed state to `Storage` before returning. Outgoing messages are collected
only after that, so nothing is sent that the disk does not back. A storage
error is fatal to the node.

**Replication details.**
- A new leader appends a no-op entry so that entries from earlier terms get
  committed.
- Followers report `ConflictTerm`/`ConflictIndex` when they reject an
  append. The leader can then skip a whole term per round trip instead of
  backing up one entry at a time.
- Once a follower accepts an append, the leader pipelines to it: it sends
  new entries without waiting for acknowledgements.
- If a pipelining follower has acknowledged nothing since the previous
  heartbeat, the heartbeat resends from its match index. Correctness does
  not depend on this, because a heartbeat to a follower with missing
  entries is rejected and the leader backs up anyway. It just saves a round
  trip.

**Node runtime.** `raft.Node` drives a Core from one goroutine with a 10ms
tick. The election timeout is 150-300ms and the heartbeat interval 30ms.
Concurrent proposals are appended as one batch with a single fsync.
Committed entries are handed to the state machine in chunks. At most 256
wait at a time, so replaying a long log after a restart does not load it
all into memory.

**Disk layout** (`<data>/`):

```
LOCK    flock'ed while a process uses the directory
state   currentTerm and votedFor, plus CRC-32C. Replaced atomically:
        write state.tmp, fsync, rename, fsync the directory
log     header (magic, first index, CRC), then one record per entry:
        len | crc32c | index | term | type | data
```

Each append writes the records, then fsyncs. When a conflict forces
truncation, the truncation is fsynced before new records overwrite that
region. On startup the log is read until the first record that is
incomplete, fails its checksum, is out of sequence, or has a lower term
than the record before it. Everything from that record on is cut off. Only
writes that were never fsynced can end up like that.

**Key-value layer.** Each log entry is a JSON command carrying op, key,
value, client ID, sequence number and a per-request nonce. Every replica
applies the same entries in the same order, including the session table
used for deduplication, so they all reach the same state. The server that
proposed a command finds its result by nonce. If a different entry is
committed at its index, it reports the proposal as lost.

## Tests

```sh
go test -race ./...            # everything (about a minute)
go test -race -short ./...     # 20 seeds per simulation, no load test (~30s)
```

**Simulation (`raft/`)** runs `raft.Core` clusters in `internal/sim`.
Everything is deterministic and comes from one seed: message delays (which
reorder messages), drops, partitions, crashes and restarts. After every
event it checks:
- at most one leader per term
- the commit index never moves backwards
- every node applies the same entry at each index
- a new leader's log contains every committed entry
- logs agree up to any entry they share (checked periodically and at the end)

The scenarios:
- elections with and without faults
- loss of a minority of nodes, and loss of quorum
- randomized faults while proposals keep arriving
- crashes timed right after a node grants a vote
- a follower that falls 3000 entries behind and catches up
- a restart of the whole cluster

Each scenario runs for 200 seeds by default.

```sh
RAFT_SIM_SEEDS=1000 go test -race ./raft/                  # more seeds
RAFT_SIM_SEED=42 RAFT_SIM_VERBOSE=1 \
  go test -run 'TestReplicationRandomFaults/n=5/seed=42' ./raft/   # reproduce one
```

A failure prints its seed and the last 300 events. Because the simulator is
deterministic, rerunning the same seeds always gives the same result. To
cover new schedules, raise `RAFT_SIM_SEEDS`.

There are also hand-built tests: Figure 7 (a)-(f), Figure 8, the receiver
side of AppendEntries, vote persistence across restart, and storage
failures. Each of these rules was broken on purpose to confirm a test then
fails: one vote per term, the log up-to-date check, persisting `votedFor`,
the AppendEntries consistency check, the Figure 8 commit rule, the
follower's commit bound, and fast backtracking.

**Storage (`storage/`):** a conformance suite plus crash recovery. Covered:
torn records, bad checksums, records out of sequence, terms going backwards,
corrupt headers, and leftover temp files.

**Node and transport:** Node tests use `memnet` with loss and delay.
Transport tests cover ordering, reconnecting, a `Send` that never blocks,
and a Raft cluster running over TCP on file storage.

**KV (`kv/`):** deduplication, redirects, `503` when there is no quorum,
detection of lost proposals, and clients surviving a leader kill.

**Integration (`test/`):**
- `TestProcess*` build the binaries and run each node as its own process,
  then:
  - SIGKILL the leader under load, then restart it
  - SIGKILL all nodes at once
  - SIGKILL random nodes for 10s on a 5-node cluster

  Afterwards every acknowledged write must be readable, and all replicas
  must hold the same number of keys.
- `TestCLI` drives the `raftkv` binary.
- `TestSustainedLoad` runs concurrent clients against a 3-node TCP cluster,
  kills the leader halfway and restarts it later. It reports throughput,
  latency, failover gap and apply backlog, then reads back every
  acknowledged write:

  ```sh
  RAFTKV_LOAD_DURATION=60s RAFTKV_LOAD_CLIENTS=8 go test -v -run TestSustainedLoad ./test/
  ```

  On an Apple-silicon Mac with 8 clients: about 225 puts/s, p50 35ms,
  failover gap about 650ms. With 64 clients: about 1,480 puts/s. A single
  fsync on that machine took 4ms, or 12ms when three processes flushed
  the same disk, which accounts for most of the latency.

## Known limits

- **No pre-vote (§9.6).** A node that was partitioned away keeps timing out
  and raising its term. When it reconnects, its higher term forces the
  current leader to step down and triggers a new election, even though the
  cluster was healthy. Uncommitted entries can be lost in the turnover, so
  clients must retry. The simulator shows this often: after a partition
  heals, terms can climb by several before things settle. A restarted node
  can do the same if it doesn't hear from the leader within its election
  timeout. The TCP transport caps its redial backoff at 100ms, below the
  150ms minimum election timeout, to prevent that.
- **No check-quorum / leader leases.** A leader that is cut off from the
  majority keeps believing it is leader until it hears a higher term. That
  is safe here because every read goes through the log, but the old leader
  keeps accepting proposals that can never commit. With check-quorum it
  would step down after an election timeout without majority contact.
- **No snapshots or log compaction.** The log grows forever. The file
  storage also keeps a copy of the whole log in memory. A restarted node
  rebuilds its state machine by replaying the whole log, in chunks of 256.
- **No membership changes.** The cluster configuration is fixed at startup.
- **Reads go through the log.** They are linearizable but cost a full
  commit round. ReadIndex or leases would make them much cheaper.
- **The client session table never shrinks.** Each client ID ever seen
  keeps one entry. Real systems expire sessions.
- **One fsync per append.** Concurrent proposals share one fsync on the
  leader, but followers fsync every append they receive. On macOS, Go's
  `File.Sync` uses `F_FULLFSYNC`, which is durable but slow.
- **SIGKILL tests don't prove fsync.** SIGKILL kills the process but leaves
  the OS page cache intact, so data written without fsync still survives.
  Those tests catch acknowledging data that was never written at all, but
  not a missing fsync. Only a power cut or OS crash would show that.
- **Transport is unauthenticated** and gob decoding is not hardened against
  hostile peers. Run it only on a trusted network.

## License

MIT; see [LICENSE](LICENSE).
