package raft

import (
	"fmt"
	"sync"
)

// MemoryStorage is a Storage kept entirely in memory. It is used by tests
// and the simulator, where "durable" means "survives a simulated crash":
// the simulator throws away a Core but keeps its MemoryStorage.
type MemoryStorage struct {
	mu   sync.Mutex
	hs   HardState
	ents []Entry // ents[i].Index == i+1
}

// NewMemoryStorage returns an empty MemoryStorage.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (s *MemoryStorage) InitialState() (HardState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs, nil
}

func (s *MemoryStorage) SetHardState(hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hs = hs
	return nil
}

func (s *MemoryStorage) FirstIndex() uint64 { return 1 }

func (s *MemoryStorage) LastIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.ents))
}

func (s *MemoryStorage) Term(i uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i == 0 {
		return 0, nil
	}
	if i > uint64(len(s.ents)) {
		return 0, ErrUnavailable
	}
	return s.ents[i-1].Term, nil
}

func (s *MemoryStorage) Entries(lo, hi uint64) ([]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lo < 1 {
		return nil, ErrCompacted
	}
	if hi > uint64(len(s.ents))+1 || lo > hi {
		return nil, ErrUnavailable
	}
	out := make([]Entry, hi-lo)
	copy(out, s.ents[lo-1:hi-1])
	return out, nil
}

func (s *MemoryStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := CheckAppend(entries, 1, uint64(len(s.ents))); err != nil {
		return err
	}
	s.ents = append(s.ents[:entries[0].Index-1], entries...)
	return nil
}

// CheckAppend validates an Append call against the current log bounds
// [first, last]. It is exported for other Storage implementations.
func CheckAppend(entries []Entry, first, last uint64) error {
	start := entries[0].Index
	if start < first || start > last+1 {
		return fmt.Errorf("raft: append at index %d outside [%d, %d]", start, first, last+1)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[i-1].Index+1 {
			return fmt.Errorf("raft: append with non-contiguous indexes %d, %d",
				entries[i-1].Index, entries[i].Index)
		}
	}
	return nil
}
