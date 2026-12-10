// Package kv is a key-value state machine replicated with Raft, its HTTP
// server and a client.
package kv

import (
	"encoding/json"
	"fmt"

	"raftkv/raft"
)

// Op is a key-value operation.
type Op string

const (
	OpGet    Op = "get"
	OpPut    Op = "put"
	OpDelete Op = "delete"
)

// Command is what goes into a Raft log entry.
type Command struct {
	Op    Op     `json:"op"`
	Key   string `json:"key"`
	Value []byte `json:"value,omitempty"`

	// ClientID and Seq give at-most-once semantics for retried requests.
	// A client has at most one request outstanding and numbers them 1, 2,
	// 3...; a retry reuses the number. Required for put and delete,
	// optional for get.
	ClientID string `json:"client,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`

	// Nonce identifies this particular proposal so the server that made it
	// can find its result. It is not part of the semantics.
	Nonce uint64 `json:"nonce"`
}

// Result is the outcome of applying a Command.
type Result struct {
	Value []byte `json:"value,omitempty"`
	Found bool   `json:"found"`
	// Err is set for requests that were not executed: "stale" for a
	// sequence number older than the client's latest, "bad command" for an
	// entry that does not decode.
	Err string `json:"err,omitempty"`
}

const (
	ErrStale      = "stale"
	ErrBadCommand = "bad command"
)

// session is the latest request executed for one client and its result.
type session struct {
	seq uint64
	res Result
}

// Store is the replicated state machine: the key-value map plus the client
// session table. It must be fed every committed entry in log order; given
// the same entries, every replica reaches the same state.
//
// Store is not safe for concurrent use.
type Store struct {
	data     map[string][]byte
	sessions map[string]session
	applied  uint64
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{data: map[string][]byte{}, sessions: map[string]session{}}
}

// EncodeCommand serialises c for a log entry.
func EncodeCommand(c Command) []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err) // cannot happen for this type
	}
	return b
}

// Apply applies a committed entry. It returns the decoded command and its
// result; ok is false for entries that carry no command (no-ops).
func (s *Store) Apply(e raft.Entry) (cmd Command, res Result, ok bool) {
	if e.Index != s.applied+1 {
		panic(fmt.Sprintf("kv: applying entry %d after %d", e.Index, s.applied))
	}
	s.applied = e.Index
	if e.Type != raft.EntryNormal {
		return Command{}, Result{}, false
	}
	if err := json.Unmarshal(e.Data, &cmd); err != nil {
		return Command{}, Result{Err: ErrBadCommand}, true
	}

	if cmd.ClientID != "" {
		sess, seen := s.sessions[cmd.ClientID]
		if seen && cmd.Seq == sess.seq {
			return cmd, sess.res, true // duplicate: do not execute again
		}
		if seen && cmd.Seq < sess.seq {
			return cmd, Result{Err: ErrStale}, true
		}
	}

	switch cmd.Op {
	case OpGet:
		res.Value, res.Found = s.data[cmd.Key]
	case OpPut:
		s.data[cmd.Key] = cmd.Value
		res.Found = true
	case OpDelete:
		_, res.Found = s.data[cmd.Key]
		delete(s.data, cmd.Key)
	default:
		res.Err = ErrBadCommand
	}
	if cmd.ClientID != "" {
		s.sessions[cmd.ClientID] = session{seq: cmd.Seq, res: res}
	}
	return cmd, res, true
}

// Applied is the index of the last applied entry.
func (s *Store) Applied() uint64 { return s.applied }

// Len is the number of keys.
func (s *Store) Len() int { return len(s.data) }

// Get reads a key directly from local state, bypassing Raft. It is only for
// tests and diagnostics: the value may be stale.
func (s *Store) Get(key string) ([]byte, bool) {
	v, ok := s.data[key]
	return v, ok
}
