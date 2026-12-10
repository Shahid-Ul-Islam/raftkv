package tcp

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"raftkv/raft"
	"raftkv/storage"
)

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

// freeAddrs reserves n loopback addresses. There is a small window in which
// another process could take a port, which is acceptable for tests.
func freeAddrs(t *testing.T, n int) []string {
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

func newT(t *testing.T, id raft.NodeID, addr string, peers map[raft.NodeID]string) *Transport {
	t.Helper()
	tr, err := New(Config{ID: id, ListenAddr: addr, Peers: peers, MaxBackoff: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tr.Close() })
	return tr
}

func recvOne(t *testing.T, tr *Transport) raft.Message {
	t.Helper()
	select {
	case m := <-tr.Receive():
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("no message received")
	}
	return raft.Message{}
}

// sendUntilReceived resends m until it arrives: delivery is best effort,
// e.g. the first message to a peer that is still starting is dropped.
func sendUntilReceived(t *testing.T, from, to *Transport, m raft.Message) raft.Message {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		from.Send(m)
		select {
		case got := <-to.Receive():
			return got
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatalf("message %v never arrived", m)
	return raft.Message{}
}

// drain discards messages until none arrives for 200ms.
func drain(tr *Transport) {
	for {
		select {
		case <-tr.Receive():
		case <-time.After(200 * time.Millisecond):
			return
		}
	}
}

func TestSendReceive(t *testing.T) {
	addrs := freeAddrs(t, 2)
	peers := map[raft.NodeID]string{"a": addrs[0], "b": addrs[1]}
	a := newT(t, "a", addrs[0], peers)
	b := newT(t, "b", addrs[1], peers)

	m := raft.Message{Type: raft.MsgAppend, From: "a", To: "b", Term: 3, PrevLogIndex: 7,
		Entries: []raft.Entry{{Index: 8, Term: 3, Data: []byte("hello")}, {Index: 9, Term: 3, Type: raft.EntryNoOp}}}
	got := sendUntilReceived(t, a, b, m)
	if got.Term != 3 || got.PrevLogIndex != 7 || len(got.Entries) != 2 ||
		string(got.Entries[0].Data) != "hello" || got.Entries[1].Type != raft.EntryNoOp {
		t.Fatalf("got %+v", got)
	}
	// And back, then a burst in order over one connection.
	sendUntilReceived(t, b, a, raft.Message{Type: raft.MsgAppendResp, From: "b", To: "a", Term: 3})
	drain(b) // duplicates from the retries above
	for i := 0; i < 500; i++ {
		a.Send(raft.Message{Type: raft.MsgAppend, From: "a", To: "b", Term: uint64(i)})
	}
	for i := 0; i < 500; i++ {
		if m := recvOne(t, b); m.Term != uint64(i) {
			t.Fatalf("message %d arrived as term %d", i, m.Term)
		}
	}
}

func TestSendNeverBlocks(t *testing.T) {
	addrs := freeAddrs(t, 2)
	tr, err := New(Config{ID: "a", ListenAddr: addrs[0], QueueSize: 4,
		Peers: map[raft.NodeID]string{"b": addrs[1]}}) // b is down
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	start := time.Now()
	for i := 0; i < 10000; i++ {
		tr.Send(raft.Message{From: "a", To: "b"})
		tr.Send(raft.Message{From: "a", To: "nobody"})
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Send blocked: 20000 sends took %v", d)
	}
	if tr.Dropped() == 0 {
		t.Fatal("nothing dropped")
	}
}

func TestReconnectAfterPeerRestart(t *testing.T) {
	addrs := freeAddrs(t, 2)
	peers := map[raft.NodeID]string{"a": addrs[0], "b": addrs[1]}
	a := newT(t, "a", addrs[0], peers)
	// a starts sending before b exists.
	a.Send(raft.Message{From: "a", To: "b", Term: 1})

	b := newT(t, "b", addrs[1], peers)
	sendUntilReceived(t, a, b, raft.Message{From: "a", To: "b", Term: 2})

	// Restart b on the same address; a's old connection is now dead.
	b.Close()
	var b2 *Transport
	eventually(t, 5*time.Second, "rebinding b's address", func() bool {
		var err error
		b2, err = New(Config{ID: "b", ListenAddr: addrs[1], Peers: peers})
		return err == nil
	})
	defer b2.Close()
	got := sendUntilReceived(t, a, b2, raft.Message{From: "a", To: "b", Term: 3})
	if got.Term != 3 {
		t.Fatalf("got term %d", got.Term)
	}
}

func TestDropsMisroutedAndBadHeader(t *testing.T) {
	addrs := freeAddrs(t, 2)
	peers := map[raft.NodeID]string{"a": addrs[0], "b": addrs[1]}
	b := newT(t, "b", addrs[1], peers)

	// A connection that does not speak the protocol is rejected.
	c, err := net.Dial("tcp", addrs[1])
	if err != nil {
		t.Fatal(err)
	}
	c.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection with bad header was not closed")
	}
	c.Close()

	// A message addressed to someone else is dropped by the receiver.
	a := newT(t, "a", addrs[0], map[raft.NodeID]string{"b": addrs[1], "c": addrs[1]})
	a.Send(raft.Message{From: "a", To: "c", Term: 1})
	got := sendUntilReceived(t, a, b, raft.Message{From: "a", To: "b", Term: 2})
	if got.To != "b" || got.Term != 2 {
		t.Fatalf("got %+v", got)
	}
}

func TestCloseIsPromptAndIdempotent(t *testing.T) {
	addrs := freeAddrs(t, 2)
	peers := map[raft.NodeID]string{"a": addrs[0], "b": addrs[1]}
	a, _ := New(Config{ID: "a", ListenAddr: addrs[0], Peers: peers})
	b, _ := New(Config{ID: "b", ListenAddr: addrs[1], Peers: peers})
	defer b.Close()
	sendUntilReceived(t, a, b, raft.Message{From: "a", To: "b"})
	sendUntilReceived(t, b, a, raft.Message{From: "b", To: "a"})
	start := time.Now()
	a.Close()
	a.Close()
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Close took %v", d)
	}
	if _, ok := <-a.Receive(); ok {
		// Drain anything buffered; the channel must end up closed.
		for range a.Receive() {
		}
	}
}

// ---------------------------------------------------------------------------
// A Raft cluster over TCP with file storage.

type tcpNode struct {
	node *raft.Node
	tr   *Transport
	st   *storage.FileStorage

	mu      sync.Mutex
	applied []raft.Entry
}

func startTCPNode(t *testing.T, id raft.NodeID, dir string, peers map[raft.NodeID]string, ids []raft.NodeID) *tcpNode {
	t.Helper()
	st, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	var tr *Transport
	eventually(t, 5*time.Second, "binding "+peers[id], func() bool {
		tr, err = New(Config{ID: id, ListenAddr: peers[id], Peers: peers, MaxBackoff: 100 * time.Millisecond})
		return err == nil
	})
	n, err := raft.StartNode(raft.NodeConfig{
		Config:    raft.Config{ID: id, Peers: ids, Storage: st},
		Transport: tr,
	})
	if err != nil {
		t.Fatal(err)
	}
	tn := &tcpNode{node: n, tr: tr, st: st}
	go func() {
		for e := range n.Committed() {
			tn.mu.Lock()
			tn.applied = append(tn.applied, e)
			tn.mu.Unlock()
		}
	}()
	return tn
}

func (n *tcpNode) stop() {
	n.node.Stop()
	n.tr.Close()
	n.st.Close()
}

func (n *tcpNode) appliedCopy() []raft.Entry {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]raft.Entry(nil), n.applied...)
}

func TestRaftClusterOverTCP(t *testing.T) {
	ids := []raft.NodeID{"n1", "n2", "n3"}
	addrs := freeAddrs(t, 3)
	peers := map[raft.NodeID]string{}
	dirs := map[raft.NodeID]string{}
	for i, id := range ids {
		peers[id] = addrs[i]
		dirs[id] = t.TempDir()
	}
	nodes := map[raft.NodeID]*tcpNode{}
	for _, id := range ids {
		nodes[id] = startTCPNode(t, id, dirs[id], peers, ids)
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				n.stop()
			}
		}
	}()

	leader := func() (raft.NodeID, bool) {
		for id, n := range nodes {
			if n != nil && n.node.Status().Role == raft.Leader {
				followers := 0
				for _, o := range nodes {
					if o != nil && o.node.Status().Leader == id {
						followers++
					}
				}
				if followers >= 2 {
					return id, true
				}
			}
		}
		return raft.None, false
	}
	// commit proposes until the entry is applied by the leader at the
	// index and term the leader gave it.
	commit := func(data string) uint64 {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			l, ok := leader()
			if !ok {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			idx, term, err := nodes[l].node.Propose(ctx, []byte(data))
			cancel()
			if err != nil {
				continue
			}
			for w := time.Now().Add(2 * time.Second); time.Now().Before(w); time.Sleep(5 * time.Millisecond) {
				a := nodes[l].appliedCopy()
				if uint64(len(a)) >= idx {
					if a[idx-1].Term == term && string(a[idx-1].Data) == data {
						return idx
					}
					break
				}
			}
		}
		t.Fatalf("could not commit %q", data)
		return 0
	}

	eventually(t, 10*time.Second, "a leader", func() bool { _, ok := leader(); return ok })
	for i := 0; i < 20; i++ {
		commit(fmt.Sprintf("a%d", i))
	}

	// Kill the leader; a new one takes over and more writes commit.
	old, _ := leader()
	nodes[old].stop()
	nodes[old] = nil
	eventually(t, 10*time.Second, "a new leader", func() bool { l, ok := leader(); return ok && l != old })
	var last uint64
	for i := 0; i < 20; i++ {
		last = commit(fmt.Sprintf("b%d", i))
	}

	// Restart it from its data directory; it must catch up and every node
	// must have applied the same entries.
	nodes[old] = startTCPNode(t, old, dirs[old], peers, ids)
	eventually(t, 10*time.Second, "all nodes to apply everything", func() bool {
		for _, n := range nodes {
			if uint64(len(n.appliedCopy())) < last {
				return false
			}
		}
		return true
	})
	ref := nodes["n1"].appliedCopy()[:last]
	for id, n := range nodes {
		a := n.appliedCopy()[:last]
		for i := range a {
			if a[i].Term != ref[i].Term || string(a[i].Data) != string(ref[i].Data) {
				t.Fatalf("%s differs from n1 at %d", id, i+1)
			}
		}
	}
	// Every acknowledged write is present.
	got := map[string]bool{}
	for _, e := range ref {
		got[string(e.Data)] = true
	}
	for i := 0; i < 20; i++ {
		for _, p := range []string{"a", "b"} {
			if k := fmt.Sprintf("%s%d", p, i); !got[k] {
				t.Fatalf("committed write %q lost", k)
			}
		}
	}
}
