package raft_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"raftkv/raft"
	"raftkv/transport/memnet"
)

// eventually polls cond until it holds or timeout passes. Timeouts are
// generous: these tests run on wall-clock time, under -race, possibly on a
// loaded machine.
func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type nodeCluster struct {
	t      *testing.T
	net    *memnet.Network
	ids    []raft.NodeID
	stores map[raft.NodeID]*raft.MemoryStorage
	nodes  map[raft.NodeID]*raft.Node

	mu      sync.Mutex
	applied map[raft.NodeID][]raft.Entry // since last start
}

func newNodeCluster(t *testing.T, n int) *nodeCluster {
	c := &nodeCluster{
		t:       t,
		net:     memnet.New(uint64(time.Now().UnixNano())),
		stores:  map[raft.NodeID]*raft.MemoryStorage{},
		nodes:   map[raft.NodeID]*raft.Node{},
		applied: map[raft.NodeID][]raft.Entry{},
	}
	for i := 1; i <= n; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i))
		c.ids = append(c.ids, id)
		c.stores[id] = raft.NewMemoryStorage()
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *nodeCluster) start(id raft.NodeID) {
	ep := c.net.Endpoint(id)
	n, err := raft.StartNode(raft.NodeConfig{
		Config:       raft.Config{ID: id, Peers: c.ids, Storage: c.stores[id]},
		Transport:    ep,
		TickInterval: 5 * time.Millisecond,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.applied[id] = nil
	c.mu.Unlock()
	go func() {
		for e := range n.Committed() {
			c.mu.Lock()
			if c.nodes[id] == n {
				c.applied[id] = append(c.applied[id], e)
			}
			c.mu.Unlock()
		}
	}()
}

func (c *nodeCluster) stop(id raft.NodeID) {
	c.mu.Lock()
	n := c.nodes[id]
	c.nodes[id] = nil
	c.mu.Unlock()
	if n != nil {
		n.Stop()
	}
}

func (c *nodeCluster) node(id raft.NodeID) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// leader returns a node that a majority of running nodes follow.
func (c *nodeCluster) leader() (raft.NodeID, bool) {
	votes := map[raft.NodeID]int{}
	for _, id := range c.ids {
		if n := c.node(id); n != nil {
			if l := n.Status().Leader; l != raft.None {
				votes[l]++
			}
		}
	}
	for l, v := range votes {
		if n := c.node(l); n != nil && v > len(c.ids)/2 && n.Status().Role == raft.Leader {
			return l, true
		}
	}
	return raft.None, false
}

func (c *nodeCluster) waitLeader() raft.NodeID {
	c.t.Helper()
	var l raft.NodeID
	eventually(c.t, 10*time.Second, "a leader", func() bool {
		var ok bool
		l, ok = c.leader()
		return ok
	})
	return l
}

// propose submits data to the current leader, retrying across leader
// changes, until it is applied by a running node at the index and term it
// was given. It returns that index.
func (c *nodeCluster) propose(data string) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		l, ok := c.leader()
		if !ok {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		idx, term, err := c.node(l).Propose(ctx, []byte(data))
		cancel()
		if err != nil {
			continue
		}
		for wait := time.Now().Add(time.Second); time.Now().Before(wait); time.Sleep(2 * time.Millisecond) {
			if e, ok := c.appliedAt(l, idx); ok {
				if e.Term == term && string(e.Data) == data {
					return idx
				}
				break // overwritten by another leader: retry
			}
		}
	}
	c.t.Fatalf("could not commit %q", data)
	return 0
}

func (c *nodeCluster) appliedAt(id raft.NodeID, idx uint64) (raft.Entry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a := c.applied[id]
	if idx == 0 || idx > uint64(len(a)) {
		return raft.Entry{}, false
	}
	return a[idx-1], true
}

// checkConverged waits until every running node has applied at least upTo
// entries and checks that they applied the same sequence.
func (c *nodeCluster) checkConverged(upTo uint64) {
	c.t.Helper()
	eventually(c.t, 10*time.Second, fmt.Sprintf("all nodes to apply %d entries", upTo), func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, id := range c.ids {
			if c.nodes[id] != nil && uint64(len(c.applied[id])) < upTo {
				return false
			}
		}
		return true
	})
	c.mu.Lock()
	defer c.mu.Unlock()
	var ref []raft.Entry
	var refID raft.NodeID
	for _, id := range c.ids {
		if c.nodes[id] == nil {
			continue
		}
		a := c.applied[id][:upTo]
		if ref == nil {
			ref, refID = a, id
			continue
		}
		for i := range a {
			if a[i].Index != ref[i].Index || a[i].Term != ref[i].Term || string(a[i].Data) != string(ref[i].Data) {
				c.t.Fatalf("%s and %s applied different entries at %d", refID, id, i+1)
			}
		}
	}
}

func TestNodeElectsAndReplicates(t *testing.T) {
	c := newNodeCluster(t, 3)
	c.net.SetDelay(0, 2*time.Millisecond)
	c.waitLeader()
	var last uint64
	for i := 0; i < 50; i++ {
		last = c.propose(fmt.Sprintf("v%d", i))
	}
	c.checkConverged(last)
}

func TestNodeConcurrentProposalsAreBatched(t *testing.T) {
	c := newNodeCluster(t, 3)
	l := c.waitLeader()
	var wg sync.WaitGroup
	idxs := make([]uint64, 200)
	errs := make([]error, 200)
	for i := range idxs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			idxs[i], _, errs[i] = c.node(l).Propose(context.Background(), []byte(fmt.Sprintf("p%d", i)))
		}()
	}
	wg.Wait()
	seen := map[uint64]bool{}
	var max uint64
	for i, err := range errs {
		if err != nil {
			t.Fatalf("proposal %d: %v", i, err)
		}
		if seen[idxs[i]] {
			t.Fatalf("index %d given twice", idxs[i])
		}
		seen[idxs[i]] = true
		max = maxU(max, idxs[i])
	}
	c.checkConverged(max)
}

func maxU(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

func TestNodeLeaderFailover(t *testing.T) {
	c := newNodeCluster(t, 3)
	c.net.SetDelay(0, 2*time.Millisecond)
	old := c.waitLeader()
	for i := 0; i < 20; i++ {
		c.propose(fmt.Sprintf("before%d", i))
	}
	c.stop(old)
	var nl raft.NodeID
	eventually(t, 10*time.Second, "a new leader", func() bool {
		l, ok := c.leader()
		nl = l
		return ok && l != old
	})
	var last uint64
	for i := 0; i < 20; i++ {
		last = c.propose(fmt.Sprintf("after%d", i))
	}
	// The old leader restarts from its storage and catches up, replaying
	// its state machine from index 1.
	c.start(old)
	c.checkConverged(last)
	t.Logf("leader %s -> %s, %d entries", old, nl, last)
}

func TestNodeLossyNetwork(t *testing.T) {
	c := newNodeCluster(t, 5)
	c.net.SetDelay(0, 5*time.Millisecond)
	c.net.SetDropRate(0.2)
	c.waitLeader()
	var last uint64
	for i := 0; i < 30; i++ {
		last = c.propose(fmt.Sprintf("v%d", i))
		if i == 10 {
			// Isolate a random node for a while.
			id := c.ids[rand.IntN(len(c.ids))]
			c.net.Isolate(id)
		}
	}
	c.net.Heal()
	c.net.SetDropRate(0)
	c.checkConverged(last)
}

func TestNodeProposeOnFollower(t *testing.T) {
	c := newNodeCluster(t, 3)
	l := c.waitLeader()
	for _, id := range c.ids {
		if id != l {
			_, _, err := c.node(id).Propose(context.Background(), []byte("x"))
			if !errors.Is(err, raft.ErrNotLeader) {
				t.Fatalf("err = %v", err)
			}
			if got := c.node(id).Status().Leader; got != l {
				t.Fatalf("follower thinks leader is %q, want %q", got, l)
			}
			return
		}
	}
}

func TestNodeStopsOnStorageFailure(t *testing.T) {
	s := &failingStorage{MemoryStorage: raft.NewMemoryStorage(), fail: true}
	n, err := raft.StartNode(raft.NodeConfig{
		Config:       raft.Config{ID: "n1", Peers: []raft.NodeID{"n1"}, Storage: s},
		Transport:    memnet.New(1).Endpoint("n1"),
		TickInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-n.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("node did not stop")
	}
	if n.Err() == nil {
		t.Fatal("no error reported")
	}
	if _, _, err := n.Propose(context.Background(), []byte("x")); !errors.Is(err, raft.ErrStopped) {
		t.Fatalf("Propose after stop: %v", err)
	}
	if _, ok := <-n.Committed(); ok {
		t.Fatal("committed channel not closed")
	}
}

// replayBacklogPeak restarts a single node whose log already holds n
// committed entries (it elects itself and commits them all at once), reads
// Committed slowly, and returns the largest apply backlog seen (by sampling
// and by the node's own counter).
func replayBacklogPeak(t *testing.T, n int, maxBacklog int) (sampled, counted uint64) {
	t.Helper()
	s := raft.NewMemoryStorage()
	ents := make([]raft.Entry, n)
	for i := range ents {
		ents[i] = raft.Entry{Index: uint64(i + 1), Term: 1, Data: []byte(fmt.Sprintf("e%d", i+1))}
	}
	s.Append(ents)
	s.SetHardState(raft.HardState{Term: 1})
	node, err := raft.StartNode(raft.NodeConfig{
		Config:          raft.Config{ID: "n1", Peers: []raft.NodeID{"n1"}, Storage: s},
		Transport:       memnet.New(1).Endpoint("n1"),
		TickInterval:    time.Millisecond,
		MaxApplyBacklog: maxBacklog,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Stop()

	var peak atomic.Uint64
	stopSampling := make(chan struct{})
	sampled2 := make(chan struct{})
	go func() {
		defer close(sampled2)
		for {
			select {
			case <-stopSampling:
				return
			default:
			}
			if cur, _ := node.ApplyBacklog(); cur > peak.Load() {
				peak.Store(cur)
			}
			time.Sleep(50 * time.Microsecond)
		}
	}()
	want := uint64(n + 1) // + the leader's no-op
	timeout := time.After(30 * time.Second)
	for next := uint64(1); next <= want; next++ {
		select {
		case e := <-node.Committed():
			if e.Index != next {
				t.Fatalf("got index %d, want %d", e.Index, next)
			}
			if next <= uint64(n) && string(e.Data) != fmt.Sprintf("e%d", next) {
				t.Fatalf("entry %d has data %q", next, e.Data)
			}
		case <-timeout:
			t.Fatalf("replay stalled at %d of %d", next, want)
		}
		if next%50 == 0 {
			time.Sleep(time.Millisecond) // slow consumer
		}
	}
	close(stopSampling)
	<-sampled2
	_, counted = node.ApplyBacklog()
	return peak.Load(), counted
}

func TestReplayApplyBacklogIsBounded(t *testing.T) {
	const n = 5000
	sampled, counted := replayBacklogPeak(t, n, 0) // default 256
	t.Logf("replay of %d entries: backlog peak sampled %d, counted %d (limit 256)", n, sampled, counted)
	if sampled > 256 || counted > 256 {
		t.Fatalf("backlog exceeded 256: sampled %d, counted %d", sampled, counted)
	}
	if counted < 128 {
		t.Fatalf("backlog peak %d: chunks are not being used (slow consumer should fill them)", counted)
	}
	// Control: with the limit effectively off, the same replay piles the
	// whole log into the backlog, so the measurement above is meaningful.
	_, uncapped := replayBacklogPeak(t, n, 1<<30)
	t.Logf("control with no cap: counted peak %d", uncapped)
	if uncapped < n {
		t.Fatalf("control: uncapped peak %d, expected about %d", uncapped, n+1)
	}
}
