package kv

import (
	"testing"

	"raftkv/raft"
)

type applier struct {
	s   *Store
	idx uint64
}

func (a *applier) apply(t *testing.T, c Command) Result {
	t.Helper()
	a.idx++
	_, res, ok := a.s.Apply(raft.Entry{Index: a.idx, Term: 1, Data: EncodeCommand(c)})
	if !ok {
		t.Fatal("command not applied")
	}
	return res
}

func TestStoreBasicOps(t *testing.T) {
	a := &applier{s: NewStore()}
	if r := a.apply(t, Command{Op: OpGet, Key: "k"}); r.Found {
		t.Fatal("found missing key")
	}
	a.apply(t, Command{Op: OpPut, Key: "k", Value: []byte("v1"), ClientID: "c", Seq: 1})
	if r := a.apply(t, Command{Op: OpGet, Key: "k"}); !r.Found || string(r.Value) != "v1" {
		t.Fatalf("get: %+v", r)
	}
	if r := a.apply(t, Command{Op: OpDelete, Key: "k", ClientID: "c", Seq: 2}); !r.Found {
		t.Fatal("delete did not find key")
	}
	if r := a.apply(t, Command{Op: OpDelete, Key: "k", ClientID: "c", Seq: 3}); r.Found {
		t.Fatal("second delete found key")
	}
	if a.s.Len() != 0 {
		t.Fatal("key still present")
	}
}

func TestStoreDeduplicatesRetries(t *testing.T) {
	a := &applier{s: NewStore()}
	a.apply(t, Command{Op: OpPut, Key: "k", Value: []byte("a"), ClientID: "c", Seq: 1})
	// Another client overwrites the key.
	a.apply(t, Command{Op: OpPut, Key: "k", Value: []byte("b"), ClientID: "d", Seq: 1})
	// c's retry of seq 1 (e.g. its first attempt was committed but the
	// reply was lost) must not overwrite d's value.
	r := a.apply(t, Command{Op: OpPut, Key: "k", Value: []byte("a"), ClientID: "c", Seq: 1})
	if r.Err != "" {
		t.Fatalf("retry: %+v", r)
	}
	if v, _ := a.s.Get("k"); string(v) != "b" {
		t.Fatalf("retry re-executed: k=%q", v)
	}
	// Deleting twice with the same seq reports the first outcome.
	a.apply(t, Command{Op: OpDelete, Key: "k", ClientID: "c", Seq: 2})
	if r := a.apply(t, Command{Op: OpDelete, Key: "k", ClientID: "c", Seq: 2}); !r.Found {
		t.Fatal("duplicate delete did not return the cached result")
	}
	// An older sequence number is rejected and changes nothing.
	r = a.apply(t, Command{Op: OpPut, Key: "k", Value: []byte("old"), ClientID: "c", Seq: 1})
	if r.Err != ErrStale {
		t.Fatalf("stale: %+v", r)
	}
	if _, ok := a.s.Get("k"); ok {
		t.Fatal("stale request executed")
	}
}

func TestStoreSkipsNoOpsAndBadEntries(t *testing.T) {
	s := NewStore()
	if _, _, ok := s.Apply(raft.Entry{Index: 1, Term: 1, Type: raft.EntryNoOp}); ok {
		t.Fatal("no-op treated as command")
	}
	_, r, ok := s.Apply(raft.Entry{Index: 2, Term: 1, Data: []byte("{not json")})
	if !ok || r.Err != ErrBadCommand {
		t.Fatalf("bad entry: %+v", r)
	}
	if s.Applied() != 2 {
		t.Fatalf("applied = %d", s.Applied())
	}
}

func TestStoreDeterministic(t *testing.T) {
	// Two replicas fed the same entries end in the same state.
	cmds := []Command{
		{Op: OpPut, Key: "a", Value: []byte("1"), ClientID: "x", Seq: 1},
		{Op: OpPut, Key: "b", Value: []byte("2"), ClientID: "y", Seq: 1},
		{Op: OpPut, Key: "a", Value: []byte("3"), ClientID: "x", Seq: 1}, // dup
		{Op: OpDelete, Key: "b", ClientID: "y", Seq: 2},
		{Op: OpPut, Key: "c", Value: []byte("4"), ClientID: "x", Seq: 2},
	}
	r1, r2 := &applier{s: NewStore()}, &applier{s: NewStore()}
	for _, c := range cmds {
		if a, b := r1.apply(t, c), r2.apply(t, c); string(a.Value) != string(b.Value) || a.Found != b.Found {
			t.Fatal("results differ")
		}
	}
	for _, k := range []string{"a", "b", "c"} {
		v1, ok1 := r1.s.Get(k)
		v2, ok2 := r2.s.Get(k)
		if ok1 != ok2 || string(v1) != string(v2) {
			t.Fatalf("replicas differ on %q", k)
		}
	}
	if v, _ := r1.s.Get("a"); string(v) != "1" {
		t.Fatalf("a = %q, want 1 (dup must not apply)", v)
	}
}

func TestStorePanicsOnGap(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic on out-of-order apply")
		}
	}()
	NewStore().Apply(raft.Entry{Index: 2, Term: 1})
}
