package storage

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"raftkv/internal/storagetest"
	"raftkv/raft"
)

func openT(t *testing.T, dir string) *FileStorage {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestFileStorageConformance(t *testing.T) {
	storagetest.Run(t, storagetest.Factory{
		New: func(t *testing.T) raft.Storage { return openT(t, t.TempDir()) },
		Reopen: func(t *testing.T, s raft.Storage) raft.Storage {
			fs := s.(*FileStorage)
			if err := fs.Close(); err != nil {
				t.Fatal(err)
			}
			return openT(t, fs.dir)
		},
	})
}

func entries(start, term uint64, n int) []raft.Entry {
	var out []raft.Entry
	for i := 0; i < n; i++ {
		out = append(out, raft.Entry{Index: start + uint64(i), Term: term, Data: []byte("payload")})
	}
	return out
}

// writeLog creates dir with a log containing es, then closes it.
func writeLog(t *testing.T, es []raft.Entry) (dir string, size int64) {
	t.Helper()
	dir = t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(es); err != nil {
		t.Fatal(err)
	}
	size = s.end
	s.Close()
	return dir, size
}

func TestRecoveryCutsTornTail(t *testing.T) {
	cases := []struct {
		name   string
		mangle func(t *testing.T, path string, size int64)
		want   uint64 // entries surviving
	}{
		{"partial record header", func(t *testing.T, p string, _ int64) {
			appendBytes(t, p, []byte{0, 0})
		}, 3},
		{"partial record body", func(t *testing.T, p string, _ int64) {
			rec := appendRecord(nil, raft.Entry{Index: 4, Term: 1, Data: []byte("hello")})
			appendBytes(t, p, rec[:len(rec)-2])
		}, 3},
		{"zero-filled extension", func(t *testing.T, p string, _ int64) {
			appendBytes(t, p, make([]byte, 4096))
		}, 3},
		{"bad checksum in last record", func(t *testing.T, p string, size int64) {
			flipByte(t, p, size-1)
		}, 2},
		{"wrong index", func(t *testing.T, p string, _ int64) {
			appendBytes(t, p, appendRecord(nil, raft.Entry{Index: 9, Term: 1}))
		}, 3},
		{"term goes backwards", func(t *testing.T, p string, _ int64) {
			appendBytes(t, p, appendRecord(nil, raft.Entry{Index: 4, Term: 0}))
		}, 3},
		{"absurd length", func(t *testing.T, p string, _ int64) {
			var b [8]byte
			binary.BigEndian.PutUint32(b[:4], 0xffffffff)
			appendBytes(t, p, b[:])
		}, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, size := writeLog(t, entries(1, 1, 3))
			path := filepath.Join(dir, logFile)
			tc.mangle(t, path, size)
			s := openT(t, dir)
			if got := s.LastIndex(); got != tc.want {
				t.Fatalf("LastIndex = %d, want %d", got, tc.want)
			}
			if s.TruncatedBytes() == 0 {
				t.Fatal("expected a truncated tail")
			}
			// The cut must be durable and the log must be appendable.
			if err := s.Append(entries(tc.want+1, 2, 1)); err != nil {
				t.Fatal(err)
			}
			s.Close()
			s = openT(t, dir)
			if s.LastIndex() != tc.want+1 || s.TruncatedBytes() != 0 {
				t.Fatalf("after reopen: last=%d truncated=%d", s.LastIndex(), s.TruncatedBytes())
			}
		})
	}
}

func TestRecoveryRejectsCorruptHeaderAndState(t *testing.T) {
	dir, _ := writeLog(t, entries(1, 1, 1))
	flipByte(t, filepath.Join(dir, logFile), 3)
	if _, err := Open(dir); err == nil {
		t.Fatal("Open succeeded with a corrupt log header")
	}

	dir = t.TempDir()
	s := openT(t, dir)
	if err := s.SetHardState(raft.HardState{Term: 3, VotedFor: "a"}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	flipByte(t, filepath.Join(dir, stateFile), 9)
	if _, err := Open(dir); err == nil {
		t.Fatal("Open succeeded with a corrupt state file")
	}
}

func TestShortHeaderIsRecreated(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, logFile), []byte("RKV"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := openT(t, dir)
	if s.LastIndex() != 0 {
		t.Fatalf("LastIndex = %d", s.LastIndex())
	}
}

func TestLeftoverStateTmpIgnored(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir)
	want := raft.HardState{Term: 2, VotedFor: "x"}
	if err := s.SetHardState(want); err != nil {
		t.Fatal(err)
	}
	s.Close()
	// A crash after writing state.tmp but before the rename.
	if err := os.WriteFile(filepath.Join(dir, stateTmp), []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	s = openT(t, dir)
	if got, _ := s.InitialState(); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestDirectoryLock(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir)
	if _, err := Open(dir); err == nil {
		t.Fatal("second Open of the same directory succeeded")
	}
	s.Close()
	openT(t, dir)
}

func appendBytes(t *testing.T, path string, b []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(b); err != nil {
		t.Fatal(err)
	}
}

func flipByte(t *testing.T, path string, off int64) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[off] ^= 0xff
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}
