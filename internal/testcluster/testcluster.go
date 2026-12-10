// Package testcluster runs a raftkv cluster inside the test process: each
// member has file storage in a temp dir, a TCP (or in-memory) transport, a
// Raft node, a KV server and an HTTP listener on a loopback port.
package testcluster

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"raftkv/kv"
	"raftkv/raft"
	"raftkv/storage"
	"raftkv/transport/memnet"
	"raftkv/transport/tcp"
)

// Options configures a cluster.
type Options struct {
	N int // default 3
	// MemNet, if set, is used instead of TCP between nodes.
	MemNet         *memnet.Network
	RequestTimeout time.Duration
	TickInterval   time.Duration
}

// Cluster is a running test cluster.
type Cluster struct {
	t    testing.TB
	opts Options
	IDs  []raft.NodeID

	RaftAddrs map[raft.NodeID]string
	HTTPAddrs map[raft.NodeID]string
	Dirs      map[raft.NodeID]string

	mu      sync.Mutex
	members map[raft.NodeID]*Member
	logger  *slog.Logger
}

// Member is one running node.
type Member struct {
	ID     raft.NodeID
	Node   *raft.Node
	Server *kv.Server
	tr     raft.Transport
	st     *storage.FileStorage
	http   *http.Server
}

// Start starts a cluster. It is shut down by t.Cleanup.
func Start(t testing.TB, opts Options) *Cluster {
	t.Helper()
	if opts.N == 0 {
		opts.N = 3
	}
	c := &Cluster{
		t: t, opts: opts,
		RaftAddrs: map[raft.NodeID]string{},
		HTTPAddrs: map[raft.NodeID]string{},
		Dirs:      map[raft.NodeID]string{},
		members:   map[raft.NodeID]*Member{},
		logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if os.Getenv("RAFTKV_TEST_LOG") != "" {
		c.logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	addrs := freeAddrs(t, 2*opts.N)
	for i := 0; i < opts.N; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i+1))
		c.IDs = append(c.IDs, id)
		c.RaftAddrs[id] = addrs[2*i]
		c.HTTPAddrs[id] = addrs[2*i+1]
		c.Dirs[id] = t.TempDir()
	}
	for _, id := range c.IDs {
		c.Restart(id)
	}
	t.Cleanup(c.Close)
	return c
}

// Restart starts id (again) from its data directory.
func (c *Cluster) Restart(id raft.NodeID) {
	c.t.Helper()
	c.mu.Lock()
	running := c.members[id] != nil
	c.mu.Unlock()
	if running {
		return
	}
	st, err := storage.Open(c.Dirs[id])
	if err != nil {
		c.t.Fatalf("open storage %s: %v", id, err)
	}
	var tr raft.Transport
	if c.opts.MemNet != nil {
		tr = c.opts.MemNet.Endpoint(id)
	} else {
		var t *tcp.Transport
		retry(c.t, "bind raft "+c.RaftAddrs[id], func() error {
			t, err = tcp.New(tcp.Config{ID: id, ListenAddr: c.RaftAddrs[id], Peers: c.RaftAddrs,
				MaxBackoff: 100 * time.Millisecond, Logger: c.logger})
			return err
		})
		tr = t
	}
	node, err := raft.StartNode(raft.NodeConfig{
		Config:       raft.Config{ID: id, Peers: c.IDs, Storage: st, Logger: c.logger},
		Transport:    tr,
		TickInterval: c.opts.TickInterval,
	})
	if err != nil {
		c.t.Fatalf("start node %s: %v", id, err)
	}
	srv := kv.NewServer(kv.ServerConfig{ID: id, Node: node, HTTPAddrs: c.HTTPAddrs,
		RequestTimeout: c.opts.RequestTimeout, Logger: c.logger})
	var ln net.Listener
	retry(c.t, "bind http "+c.HTTPAddrs[id], func() error {
		ln, err = net.Listen("tcp", c.HTTPAddrs[id])
		return err
	})
	hs := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go hs.Serve(ln)
	c.mu.Lock()
	c.members[id] = &Member{ID: id, Node: node, Server: srv, tr: tr, st: st, http: hs}
	c.mu.Unlock()
}

// Kill stops id abruptly: HTTP connections are dropped, the node stops,
// files are closed. Everything Raft acknowledged was already fsynced, so
// this loses exactly what a crash would.
func (c *Cluster) Kill(id raft.NodeID) {
	c.mu.Lock()
	m := c.members[id]
	delete(c.members, id)
	c.mu.Unlock()
	if m == nil {
		return
	}
	m.http.Close()
	m.Node.Stop()
	m.tr.Close()
	<-m.Server.Done()
	m.st.Close()
}

// Close kills every member.
func (c *Cluster) Close() {
	for _, id := range c.IDs {
		c.Kill(id)
	}
}

// Member returns the running member id, or nil.
func (c *Cluster) Member(id raft.NodeID) *Member {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.members[id]
}

// Leader returns a running leader that a majority of the cluster follows.
func (c *Cluster) Leader() (raft.NodeID, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, m := range c.members {
		st := m.Node.Status()
		if st.Role != raft.Leader {
			continue
		}
		n := 0
		for _, o := range c.members {
			if ost := o.Node.Status(); ost.Leader == id && ost.Term == st.Term {
				n++
			}
		}
		if n > len(c.IDs)/2 {
			return id, true
		}
	}
	return raft.None, false
}

// WaitLeader waits up to 10s for a leader.
func (c *Cluster) WaitLeader() raft.NodeID {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if l, ok := c.Leader(); ok {
			return l
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("no leader within 10s")
	return raft.None
}

// HTTPList returns every node's HTTP address.
func (c *Cluster) HTTPList() []string {
	var out []string
	for _, id := range c.IDs {
		out = append(out, c.HTTPAddrs[id])
	}
	return out
}

// Client returns a new client for the cluster.
func (c *Cluster) Client() *kv.Client { return kv.NewClient(c.HTTPList()) }

// WaitApplied waits until every running member has applied at least the
// leader's commit index as of the call.
func (c *Cluster) WaitApplied(timeout time.Duration) {
	c.t.Helper()
	l := c.WaitLeader()
	target := c.Member(l).Node.Status().Commit
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for ctx.Err() == nil {
		ok := true
		c.mu.Lock()
		for _, m := range c.members {
			if m.Server.Status().Applied < target {
				ok = false
			}
		}
		c.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("members did not apply up to %d within %v", target, timeout)
}

func retry(t testing.TB, what string, f func() error) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := f()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %v", what, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func freeAddrs(t testing.TB, n int) []string {
	t.Helper()
	var out []string
	var ls []net.Listener
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out
}
