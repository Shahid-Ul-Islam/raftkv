// Package storagetest is a conformance suite for raft.Storage
// implementations.
package storagetest

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"raftkv/raft"
)

// Factory opens a storage. reopen simulates a restart of the same storage:
// it must close s and return a new instance over the same durable state.
type Factory struct {
	New    func(t *testing.T) raft.Storage
	Reopen func(t *testing.T, s raft.Storage) raft.Storage
}

func ents(start, term uint64, n int) []raft.Entry {
	out := make([]raft.Entry, n)
	for i := range out {
		idx := start + uint64(i)
		out[i] = raft.Entry{Index: idx, Term: term, Data: []byte(fmt.Sprintf("e%d-t%d", idx, term))}
	}
	return out
}

func wantLog(t *testing.T, s raft.Storage, want []raft.Entry) {
	t.Helper()
	if got := s.LastIndex(); got != uint64(len(want)) {
		t.Fatalf("LastIndex = %d, want %d", got, len(want))
	}
	got, err := s.Entries(1, uint64(len(want))+1)
	if err != nil {
		t.Fatalf("Entries: %v", err)
	}
	for i := range got {
		if len(got[i].Data) == 0 {
			got[i].Data = nil
		}
	}
	w := append([]raft.Entry(nil), want...)
	for i := range w {
		if len(w[i].Data) == 0 {
			w[i].Data = nil
		}
	}
	if !reflect.DeepEqual(got, w) {
		t.Fatalf("log mismatch\n got: %v\nwant: %v", got, w)
	}
	for _, e := range want {
		term, err := s.Term(e.Index)
		if err != nil || term != e.Term {
			t.Fatalf("Term(%d) = %d, %v; want %d", e.Index, term, err, e.Term)
		}
	}
}

// Run runs the conformance suite.
func Run(t *testing.T, f Factory) {
	t.Run("Empty", func(t *testing.T) {
		s := f.New(t)
		hs, err := s.InitialState()
		if err != nil || hs != (raft.HardState{}) {
			t.Fatalf("InitialState = %+v, %v", hs, err)
		}
		if s.FirstIndex() != 1 || s.LastIndex() != 0 {
			t.Fatalf("First/Last = %d/%d, want 1/0", s.FirstIndex(), s.LastIndex())
		}
		if term, err := s.Term(0); term != 0 || err != nil {
			t.Fatalf("Term(0) = %d, %v", term, err)
		}
		if _, err := s.Term(1); !errors.Is(err, raft.ErrUnavailable) {
			t.Fatalf("Term(1) err = %v, want ErrUnavailable", err)
		}
		if got, err := s.Entries(1, 1); err != nil || len(got) != 0 {
			t.Fatalf("Entries(1,1) = %v, %v", got, err)
		}
	})

	t.Run("HardStatePersists", func(t *testing.T) {
		s := f.New(t)
		want := raft.HardState{Term: 7, VotedFor: "n2"}
		if err := s.SetHardState(want); err != nil {
			t.Fatal(err)
		}
		s = f.Reopen(t, s)
		got, err := s.InitialState()
		if err != nil || got != want {
			t.Fatalf("after reopen: %+v, %v; want %+v", got, err, want)
		}
		want = raft.HardState{Term: 8}
		if err := s.SetHardState(want); err != nil {
			t.Fatal(err)
		}
		s = f.Reopen(t, s)
		if got, _ := s.InitialState(); got != want {
			t.Fatalf("after second reopen: %+v; want %+v", got, want)
		}
	})

	t.Run("AppendAndReopen", func(t *testing.T) {
		s := f.New(t)
		log := ents(1, 1, 3)
		if err := s.Append(log); err != nil {
			t.Fatal(err)
		}
		more := ents(4, 2, 2)
		more = append(more, raft.Entry{Index: 6, Term: 2, Type: raft.EntryNoOp})
		if err := s.Append(more); err != nil {
			t.Fatal(err)
		}
		log = append(log, more...)
		wantLog(t, s, log)
		s = f.Reopen(t, s)
		wantLog(t, s, log)
	})

	t.Run("AppendReplacesSuffix", func(t *testing.T) {
		s := f.New(t)
		if err := s.Append(ents(1, 1, 5)); err != nil {
			t.Fatal(err)
		}
		// Overwrite 3..5 with a shorter suffix from a later term.
		repl := ents(3, 2, 1)
		if err := s.Append(repl); err != nil {
			t.Fatal(err)
		}
		want := append(ents(1, 1, 2), repl...)
		wantLog(t, s, want)
		if _, err := s.Term(4); !errors.Is(err, raft.ErrUnavailable) {
			t.Fatalf("Term(4) after truncation: err = %v", err)
		}
		s = f.Reopen(t, s)
		wantLog(t, s, want)
		// And append after the replacement.
		if err := s.Append(ents(4, 3, 2)); err != nil {
			t.Fatal(err)
		}
		want = append(want, ents(4, 3, 2)...)
		s = f.Reopen(t, s)
		wantLog(t, s, want)
	})

	t.Run("AppendSameSizeSuffix", func(t *testing.T) {
		// Replacement records with exactly the same encoded size as the
		// ones they replace (the case that motivates fsync-after-truncate).
		s := f.New(t)
		if err := s.Append(ents(1, 1, 4)); err != nil {
			t.Fatal(err)
		}
		if err := s.Append(ents(2, 2, 3)); err != nil {
			t.Fatal(err)
		}
		want := append(ents(1, 1, 1), ents(2, 2, 3)...)
		s = f.Reopen(t, s)
		wantLog(t, s, want)
	})

	t.Run("AppendRejectsGaps", func(t *testing.T) {
		s := f.New(t)
		if err := s.Append(ents(1, 1, 2)); err != nil {
			t.Fatal(err)
		}
		if err := s.Append(ents(4, 1, 1)); err == nil {
			t.Fatal("append leaving a gap succeeded")
		}
		bad := []raft.Entry{{Index: 3, Term: 1}, {Index: 5, Term: 1}}
		if err := s.Append(bad); err == nil {
			t.Fatal("non-contiguous append succeeded")
		}
		wantLog(t, s, ents(1, 1, 2))
	})

	t.Run("EntriesAreCopies", func(t *testing.T) {
		s := f.New(t)
		in := ents(1, 1, 2)
		if err := s.Append(in); err != nil {
			t.Fatal(err)
		}
		got, _ := s.Entries(1, 3)
		got[0].Term = 99
		if term, _ := s.Term(1); term != 1 {
			t.Fatalf("caller modification leaked into storage")
		}
	})
}
