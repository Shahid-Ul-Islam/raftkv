package raft_test

import (
	"testing"

	"raftkv/internal/storagetest"
	"raftkv/raft"
)

func TestMemoryStorageConformance(t *testing.T) {
	storagetest.Run(t, storagetest.Factory{
		New:    func(t *testing.T) raft.Storage { return raft.NewMemoryStorage() },
		Reopen: func(t *testing.T, s raft.Storage) raft.Storage { return s },
	})
}
