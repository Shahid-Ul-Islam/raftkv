// Package memnet is an in-memory raft.Transport for tests of the Node
// runtime: real goroutines and timers, with configurable loss, delay,
// reordering and partitions.
//
// Unlike internal/sim it is not deterministic (it runs on wall-clock time),
// so tests using it must wait for conditions rather than for fixed times.
package memnet

import (
	"math/rand/v2"
	"sync"
	"time"

	"raftkv/raft"
)

// Network connects Endpoints.
type Network struct {
	mu        sync.Mutex
	rng       *rand.Rand
	endpoints map[raft.NodeID]*Endpoint
	drop      float64
	minDelay  time.Duration
	maxDelay  time.Duration
	cut       map[[2]raft.NodeID]bool
}

// New creates a network with no faults.
func New(seed uint64) *Network {
	return &Network{
		rng:       rand.New(rand.NewPCG(seed, seed+1)),
		endpoints: map[raft.NodeID]*Endpoint{},
		cut:       map[[2]raft.NodeID]bool{},
	}
}

// Endpoint returns a fresh endpoint for id, replacing (and closing) any
// previous one, as when a node restarts.
func (n *Network) Endpoint(id raft.NodeID) *Endpoint {
	n.mu.Lock()
	defer n.mu.Unlock()
	if old := n.endpoints[id]; old != nil {
		old.closeLocked()
	}
	e := &Endpoint{net: n, id: id, recv: make(chan raft.Message, 4096)}
	n.endpoints[id] = e
	return e
}

// SetDropRate sets the probability that a message is lost.
func (n *Network) SetDropRate(p float64) {
	n.mu.Lock()
	n.drop = p
	n.mu.Unlock()
}

// SetDelay makes each message take a random time in [min, max]. Messages
// are therefore reordered whenever max > min.
func (n *Network) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	n.minDelay, n.maxDelay = min, max
	n.mu.Unlock()
}

// Isolate cuts all links to and from id.
func (n *Network) Isolate(id raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for other := range n.endpoints {
		if other != id {
			n.cut[[2]raft.NodeID{id, other}] = true
			n.cut[[2]raft.NodeID{other, id}] = true
		}
	}
}

// Heal restores all links.
func (n *Network) Heal() {
	n.mu.Lock()
	clear(n.cut)
	n.mu.Unlock()
}

// Endpoint is one node's raft.Transport.
type Endpoint struct {
	net    *Network
	id     raft.NodeID
	recv   chan raft.Message
	closed bool // guarded by net.mu
}

func (e *Endpoint) Send(m raft.Message) {
	n := e.net
	n.mu.Lock()
	defer n.mu.Unlock()
	if e.closed || n.cut[[2]raft.NodeID{m.From, m.To}] || (n.drop > 0 && n.rng.Float64() < n.drop) {
		return
	}
	m.Entries = cloneEntries(m.Entries) // no sharing between nodes
	delay := n.minDelay
	if n.maxDelay > n.minDelay {
		delay += time.Duration(n.rng.Int64N(int64(n.maxDelay - n.minDelay)))
	}
	if delay == 0 {
		n.deliverLocked(m)
		return
	}
	time.AfterFunc(delay, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.deliverLocked(m)
	})
}

// deliverLocked hands m to its destination if it is up and reachable now.
func (n *Network) deliverLocked(m raft.Message) {
	dst := n.endpoints[m.To]
	if dst == nil || dst.closed || n.cut[[2]raft.NodeID{m.From, m.To}] {
		return
	}
	select {
	case dst.recv <- m:
	default: // receiver overwhelmed: drop, like a full socket buffer
	}
}

func (e *Endpoint) Receive() <-chan raft.Message { return e.recv }

func (e *Endpoint) Close() error {
	e.net.mu.Lock()
	defer e.net.mu.Unlock()
	e.closeLocked()
	return nil
}

func (e *Endpoint) closeLocked() {
	// The receive channel is left open: closing it would race with a
	// reader, and the Node stops before its transport is closed anyway.
	e.closed = true
}

func cloneEntries(in []raft.Entry) []raft.Entry {
	if in == nil {
		return nil
	}
	out := make([]raft.Entry, len(in))
	for i, e := range in {
		e.Data = append([]byte(nil), e.Data...)
		out[i] = e
	}
	return out
}

var _ raft.Transport = (*Endpoint)(nil)
