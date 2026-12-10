# raftkv

A distributed key-value store built on the Raft consensus algorithm, written
in Go using only the standard library. It follows the extended Raft paper,
*In Search of an Understandable Consensus Algorithm* (Ongaro and Ousterhout).

> Work in progress. Done so far: durable storage, the Raft core (elections,
> replication, fast log backtracking, Figure 8 commit rule), a deterministic
> simulator, the `Node` runtime and a TCP transport. Still to come: the
> key-value layer with its HTTP API, the CLIs, integration tests, and full
> instructions for running a cluster.

## Layout

| Package | Purpose |
|---|---|
| `raft` | Deterministic Raft `Core` (logical time, no I/O), `Node` runtime, `Storage` and `Transport` interfaces |
| `storage` | File-backed `Storage`: atomically replaced `state` file plus a checksummed append-only `log` |
| `transport/tcp` | TCP `Transport` (gob over one long-lived connection per peer) |
| `transport/memnet` | In-memory `Transport` with loss, delay, reordering and isolation, for tests |
| `internal/sim` | Deterministic cluster simulator with invariant checks |
| `internal/storagetest` | Conformance suite for `Storage` implementations |

## Tests

```sh
go test -race ./...                           # everything, 200 seeds per simulation
RAFT_SIM_SEEDS=1000 go test -race ./raft/     # more seeds
RAFT_SIM_SEED=42 RAFT_SIM_VERBOSE=1 go test -run TestReplicationRandomFaults/n=5/seed=42 ./raft/
```

Simulation failures print the seed and a trace of recent events. Rerun with
`RAFT_SIM_SEED` to reproduce one exactly.

## Known limits

- **No pre-vote (§9.6).** A node that was partitioned away keeps timing out
  and raising its term. When it reconnects, its higher term forces the
  current leader to step down and triggers a new election, even though the
  cluster was healthy. Uncommitted entries can be lost in the turnover, so
  clients must retry. The simulator shows this often: after a partition
  heals, terms can climb by several before things settle.
- **No check-quorum / leader leases.** A leader that is cut off from the
  majority keeps believing it is leader until it hears a higher term. That
  is safe here because every read goes through the log, but the old leader
  keeps accepting proposals that can never commit. With check-quorum it
  would step down after an election timeout without majority contact.
- **No snapshots or log compaction.** The log grows forever. The file
  storage also keeps a copy of the whole log in memory. A restarted node
  rebuilds its state machine by replaying the whole log.
- **No membership changes.** The cluster configuration is fixed at startup.
- **One fsync per append, no group commit across RPCs.** Concurrent client
  proposals are batched into a single append, but each follower append
  syncs separately. On macOS, Go's `File.Sync` uses `F_FULLFSYNC`, which is
  durable but slow (milliseconds per call).
- **Transport is unauthenticated** and gob decoding is not hardened against
  hostile peers. Run it only on a trusted network.
