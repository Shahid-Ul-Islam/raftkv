// Package raft implements the Raft consensus algorithm as described in
// "In Search of an Understandable Consensus Algorithm (Extended Version)"
// by Diego Ongaro and John Ousterhout.
//
// The package is split in two layers:
//
//   - Core is a deterministic state machine. It has no goroutines, no
//     network and no wall clock: time advances only when Tick is called and
//     messages arrive only through Step. Tests drive it directly.
//   - Node wraps a Core with a goroutine, a ticker, a Transport and an apply
//     channel. Production code uses Node.
package raft

import (
	"errors"
	"fmt"
)

// NodeID identifies a member of the cluster. The empty string means "none".
type NodeID string

// None is the zero NodeID, used for "no vote" and "no known leader".
const None NodeID = ""

// EntryType distinguishes client commands from internal entries.
type EntryType uint8

const (
	// EntryNormal carries an opaque client command.
	EntryNormal EntryType = iota
	// EntryNoOp is appended by a new leader at the start of its term so that
	// entries from previous terms can be committed (paper §5.4.2, §8).
	EntryNoOp
)

func (t EntryType) String() string {
	switch t {
	case EntryNormal:
		return "normal"
	case EntryNoOp:
		return "noop"
	}
	return fmt.Sprintf("EntryType(%d)", uint8(t))
}

// Entry is one record in the replicated log.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// HardState is the persistent per-node state from Figure 2 that is not part
// of the log.
type HardState struct {
	Term     uint64
	VotedFor NodeID
}

// Role is the current role of a node.
type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("Role(%d)", uint8(r))
}

// Errors returned by Storage implementations.
var (
	// ErrCompacted means the requested index is below FirstIndex. It cannot
	// happen until log compaction exists, but callers handle it already.
	ErrCompacted = errors.New("raft: requested index is compacted")
	// ErrUnavailable means the requested index is above LastIndex.
	ErrUnavailable = errors.New("raft: requested index is unavailable")
)

// Storage is the durable state of one node: its HardState and its log.
//
// Every method that modifies state must make the change durable (fsync)
// before returning. Core relies on this: it sends no message that depends on
// a change until the call that made the change has returned.
//
// Indexes are absolute log indexes, starting at 1. FirstIndex is 1 until log
// compaction is implemented; the interface is shaped so compaction can raise
// it later without changing callers.
type Storage interface {
	// InitialState returns the persisted HardState (zero value if none).
	InitialState() (HardState, error)
	// SetHardState durably replaces the HardState.
	SetHardState(HardState) error

	// FirstIndex is the index of the first entry available.
	FirstIndex() uint64
	// LastIndex is the index of the last entry, or FirstIndex-1 if empty.
	LastIndex() uint64
	// Term returns the term of entry i. For i == FirstIndex-1 it returns the
	// term of the entry just before the log (0 when nothing is compacted).
	Term(i uint64) (uint64, error)
	// Entries returns entries in [lo, hi).
	Entries(lo, hi uint64) ([]Entry, error)

	// Append durably writes entries. entries[0].Index must be in
	// [FirstIndex, LastIndex+1]; any existing entries at or after
	// entries[0].Index are discarded first. Indexes must be contiguous.
	Append(entries []Entry) error
}
