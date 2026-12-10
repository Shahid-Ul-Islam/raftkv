// Package sim is a deterministic simulator for raft.Core clusters.
//
// Everything runs in the calling goroutine. Time is a counter of
// "substeps"; each node ticks once every SubstepsPerTick substeps (with a
// per-node phase offset). Messages get a random delay, so they are
// naturally reordered; they can also be dropped, and links can be cut to
// make partitions. Nodes can crash (their Core is thrown away, their
// MemoryStorage is kept) and restart.
//
// Every random choice comes from one seeded generator, so a seed reproduces
// a run exactly. Invariants are checked after every event; a violation
// fails the test with the seed and the recent event trace.
package sim

import (
	"container/heap"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"raftkv/raft"
)

// Options configures a simulated cluster. Zero values get defaults.
type Options struct {
	N                int     // number of nodes (default 3)
	ElectionTick     int     // default 10
	HeartbeatTick    int     // default 1
	SubstepsPerTick  int     // default 10
	MinDelay         int     // message delay in substeps, default 1
	MaxDelay         int     // default 10 (one tick)
	DropRate         float64 // probability a message is lost, default 0
	MaxEntriesPerMsg int     // default 0 (Core's default)
}

func (o *Options) defaults() {
	if o.N == 0 {
		o.N = 3
	}
	if o.ElectionTick == 0 {
		o.ElectionTick = 10
	}
	if o.HeartbeatTick == 0 {
		o.HeartbeatTick = 1
	}
	if o.SubstepsPerTick == 0 {
		o.SubstepsPerTick = 10
	}
	if o.MinDelay == 0 {
		o.MinDelay = 1
	}
	if o.MaxDelay == 0 {
		o.MaxDelay = 10
	}
}

// Stats counts what happened during a run.
type Stats struct {
	Sent, Delivered, Dropped int
	Elections                int // number of times some node became leader
	Crashes                  int
}

// Cluster is a simulated Raft cluster.
type Cluster struct {
	t    testing.TB
	seed uint64
	opts Options
	rng  *rand.Rand

	IDs    []raft.NodeID
	cores  map[raft.NodeID]*raft.Core // nil while crashed
	stores map[raft.NodeID]*raft.MemoryStorage
	phase  map[raft.NodeID]int

	now   int64
	queue msgQueue
	cut   map[[2]raft.NodeID]bool
	Drop  float64 // current drop rate; starts at Options.DropRate

	// CrashAfterVote is the probability that a node crashes immediately
	// after granting a vote (the reply has already been sent). It restarts
	// after a random delay in [RestartMin, RestartMax] substeps; 0 means at
	// once, so requests already in flight to it are not lost. This aims
	// faults at the window where a node that forgot its vote on restart
	// could vote twice in one term.
	CrashAfterVote         float64
	RestartMin, RestartMax int
	restartAt              map[raft.NodeID]int64

	// Invariant bookkeeping.
	leaderOf  map[uint64]raft.NodeID // term -> leader (Election Safety)
	wasLeader map[raft.NodeID]uint64 // term in which node was last seen leading
	committed []raft.Entry           // global sequence of applied entries
	applied   map[raft.NodeID]uint64 // per node, reset on restart
	commit    map[raft.NodeID]uint64 // per node, reset on restart

	Stats Stats

	trace     []string
	traceNext int
	logger    *slog.Logger
}

const traceLen = 300

// New creates a cluster of opts.N nodes named n1..nN.
func New(t testing.TB, seed uint64, opts Options) *Cluster {
	opts.defaults()
	c := &Cluster{
		t:         t,
		seed:      seed,
		opts:      opts,
		rng:       rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		cores:     map[raft.NodeID]*raft.Core{},
		stores:    map[raft.NodeID]*raft.MemoryStorage{},
		phase:     map[raft.NodeID]int{},
		cut:       map[[2]raft.NodeID]bool{},
		Drop:      opts.DropRate,
		leaderOf:  map[uint64]raft.NodeID{},
		wasLeader: map[raft.NodeID]uint64{},
		applied:   map[raft.NodeID]uint64{},
		commit:    map[raft.NodeID]uint64{},
		trace:     make([]string, traceLen),
		logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if os.Getenv("RAFT_SIM_VERBOSE") != "" {
		c.logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	for i := 1; i <= opts.N; i++ {
		c.IDs = append(c.IDs, raft.NodeID(fmt.Sprintf("n%d", i)))
	}
	for _, id := range c.IDs {
		c.stores[id] = raft.NewMemoryStorage()
		c.phase[id] = c.rng.IntN(opts.SubstepsPerTick)
		c.start(id)
	}
	return c
}

func (c *Cluster) start(id raft.NodeID) {
	core, err := raft.NewCore(raft.Config{
		ID:               id,
		Peers:            c.IDs,
		ElectionTick:     c.opts.ElectionTick,
		HeartbeatTick:    c.opts.HeartbeatTick,
		MaxEntriesPerMsg: c.opts.MaxEntriesPerMsg,
		Storage:          c.stores[id],
		Rand:             rand.New(rand.NewPCG(c.rng.Uint64(), c.rng.Uint64())),
		Logger:           c.logger,
	})
	if err != nil {
		c.fatalf("start %s: %v", id, err)
	}
	c.cores[id] = core
	c.applied[id] = 0
	c.commit[id] = 0
}

// Seed returns the cluster's seed.
func (c *Cluster) Seed() uint64 { return c.seed }

// Now returns the current time in substeps.
func (c *Cluster) Now() int64 { return c.now }

// Core returns the live Core for id, or nil if it is crashed.
func (c *Cluster) Core(id raft.NodeID) *raft.Core { return c.cores[id] }

// Storage returns the durable storage of id.
func (c *Cluster) Storage(id raft.NodeID) *raft.MemoryStorage { return c.stores[id] }

// Committed returns the global sequence of entries applied so far.
func (c *Cluster) Committed() []raft.Entry { return c.committed }

// ---------------------------------------------------------------------------
// Faults

// Crash stops id. Messages to it are dropped until Restart.
func (c *Cluster) Crash(id raft.NodeID) {
	if c.cores[id] == nil {
		return
	}
	c.cores[id] = nil
	c.Stats.Crashes++
	c.tracef("CRASH %s", id)
}

// Restart boots id again from its storage.
func (c *Cluster) Restart(id raft.NodeID) {
	delete(c.restartAt, id)
	if c.cores[id] != nil {
		return
	}
	c.tracef("RESTART %s", id)
	c.start(id)
	c.afterEvent(id)
}

// Up reports whether id is running.
func (c *Cluster) Up(id raft.NodeID) bool { return c.cores[id] != nil }

// Partition cuts every link between nodes in different groups. Nodes not
// listed in any group are isolated.
func (c *Cluster) Partition(groups ...[]raft.NodeID) {
	group := map[raft.NodeID]int{}
	for i, g := range groups {
		for _, id := range g {
			group[id] = i + 1
		}
	}
	clear(c.cut)
	for _, a := range c.IDs {
		for _, b := range c.IDs {
			if a != b && (group[a] == 0 || group[a] != group[b]) {
				c.cut[[2]raft.NodeID{a, b}] = true
			}
		}
	}
	c.tracef("PARTITION %v", groups)
}

// Isolate cuts all links to and from id, keeping other cuts.
func (c *Cluster) Isolate(id raft.NodeID) {
	for _, o := range c.IDs {
		if o != id {
			c.cut[[2]raft.NodeID{id, o}] = true
			c.cut[[2]raft.NodeID{o, id}] = true
		}
	}
	c.tracef("ISOLATE %s", id)
}

// CutLink cuts the one-way link from -> to.
func (c *Cluster) CutLink(from, to raft.NodeID) { c.cut[[2]raft.NodeID{from, to}] = true }

// Heal restores all links.
func (c *Cluster) Heal() {
	clear(c.cut)
	c.tracef("HEAL")
}

// ---------------------------------------------------------------------------
// Running

// Step advances time by one substep: due messages are delivered, then nodes
// whose tick falls on this substep tick, in random order.
func (c *Cluster) Step() {
	c.now++
	for _, id := range c.IDs {
		if at, ok := c.restartAt[id]; ok && at <= c.now {
			delete(c.restartAt, id)
			c.Restart(id)
		}
	}
	for len(c.queue) > 0 && c.queue[0].at <= c.now {
		f := heap.Pop(&c.queue).(*flight)
		m := f.m
		core := c.cores[m.To]
		if core == nil || c.cut[[2]raft.NodeID{m.From, m.To}] {
			c.Stats.Dropped++
			continue
		}
		c.Stats.Delivered++
		c.tracef("deliver %s %s", m, msgDetail(m))
		if err := core.Step(m); err != nil {
			c.fatalf("%s Step: %v", m.To, err)
		}
		c.afterEvent(m.To)
	}
	order := slices.Clone(c.IDs)
	c.rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	for _, id := range order {
		core := c.cores[id]
		if core == nil || (c.now+int64(c.phase[id]))%int64(c.opts.SubstepsPerTick) != 0 {
			continue
		}
		if err := core.Tick(); err != nil {
			c.fatalf("%s Tick: %v", id, err)
		}
		c.afterEvent(id)
	}
}

// RunTicks runs for n ticks.
func (c *Cluster) RunTicks(n int) {
	for i := 0; i < n*c.opts.SubstepsPerTick; i++ {
		c.Step()
	}
}

// RunUntil steps until cond is true or maxTicks pass. It reports whether
// cond became true.
func (c *Cluster) RunUntil(maxTicks int, cond func() bool) bool {
	for i := 0; i < maxTicks*c.opts.SubstepsPerTick; i++ {
		if cond() {
			return true
		}
		c.Step()
	}
	return cond()
}

// afterEvent collects output from id and checks invariants.
func (c *Cluster) afterEvent(id raft.NodeID) {
	core := c.cores[id]
	grantedVote := false
	for _, m := range core.Messages() {
		if m.Type == raft.MsgVoteResp && m.Success {
			grantedVote = true
		}
		c.Stats.Sent++
		if c.cut[[2]raft.NodeID{m.From, m.To}] || (c.Drop > 0 && c.rng.Float64() < c.Drop) {
			c.Stats.Dropped++
			continue
		}
		delay := c.opts.MinDelay + c.rng.IntN(c.opts.MaxDelay-c.opts.MinDelay+1)
		// The random tiebreak reorders messages that arrive in the same
		// substep, including ones on the same link.
		heap.Push(&c.queue, &flight{at: c.now + int64(delay), tie: c.rng.Uint64(), m: m})
	}
	c.checkNode(id)
	if grantedVote && c.CrashAfterVote > 0 && c.rng.Float64() < c.CrashAfterVote {
		c.tracef("crash after granting a vote:")
		c.Crash(id)
		if c.restartAt == nil {
			c.restartAt = map[raft.NodeID]int64{}
		}
		lo, hi := c.RestartMin, max(c.RestartMax, c.RestartMin)
		if d := lo + c.rng.IntN(hi-lo+1); d == 0 {
			c.Restart(id) // immediate reboot: only volatile state is lost
		} else {
			c.restartAt[id] = c.now + int64(d)
		}
	}
}

// ---------------------------------------------------------------------------
// Invariants

func (c *Cluster) checkNode(id raft.NodeID) {
	core := c.cores[id]
	st := core.Status()

	// Election Safety: at most one leader per term.
	if st.Role == raft.Leader {
		if other, ok := c.leaderOf[st.Term]; ok && other != id {
			c.fatalf("election safety: %s and %s both leader in term %d", other, id, st.Term)
		}
		if _, ok := c.leaderOf[st.Term]; !ok {
			c.leaderOf[st.Term] = id
			c.Stats.Elections++
			c.tracef("LEADER %s term %d", id, st.Term)
		}
		if c.wasLeader[id] != st.Term {
			c.wasLeader[id] = st.Term
			c.checkLeaderCompleteness(id)
		}
	}

	// Commit index never moves backwards while a node is up.
	if st.Commit < c.commit[id] {
		c.fatalf("%s commit index went from %d to %d", id, c.commit[id], st.Commit)
	}
	c.commit[id] = st.Commit
	if st.Commit > st.LastIndex {
		c.fatalf("%s commit %d beyond last index %d", id, st.Commit, st.LastIndex)
	}

	c.collectApplied(id)
}

// collectApplied drains committed entries from id and checks State Machine
// Safety: every node applies the same entry at each index.
func (c *Cluster) collectApplied(id raft.NodeID) {
	ents, err := c.cores[id].CommittedEntries(0)
	if err != nil {
		c.fatalf("%s CommittedEntries: %v", id, err)
	}
	for _, e := range ents {
		if e.Index != c.applied[id]+1 {
			c.fatalf("%s applied index %d after %d", id, e.Index, c.applied[id])
		}
		c.applied[id] = e.Index
		if e.Index <= uint64(len(c.committed)) {
			want := c.committed[e.Index-1]
			if !sameEntry(e, want) {
				c.fatalf("state machine safety: %s applied %s at %d, but %s was applied before",
					id, entryString(e), e.Index, entryString(want))
			}
			continue
		}
		c.committed = append(c.committed, e)
		c.tracef("COMMITTED %s by %s", entryString(e), id)
	}
}

// checkLeaderCompleteness: a new leader's log holds every committed entry.
func (c *Cluster) checkLeaderCompleteness(id raft.NodeID) {
	s := c.stores[id]
	if s.LastIndex() < uint64(len(c.committed)) {
		c.fatalf("leader completeness: new leader %s has last index %d < committed %d",
			id, s.LastIndex(), len(c.committed))
	}
	if len(c.committed) == 0 {
		return
	}
	got, _ := s.Entries(1, uint64(len(c.committed))+1)
	for i := range got {
		if !sameEntry(got[i], c.committed[i]) {
			c.fatalf("leader completeness: new leader %s has %s at %d, committed is %s",
				id, entryString(got[i]), i+1, entryString(c.committed[i]))
		}
	}
}

// CheckLogMatching verifies the Log Matching Property over all pairs of
// nodes (crashed ones included, from their storage): if two logs hold an
// entry with the same index and term, they are identical up to it.
func (c *Cluster) CheckLogMatching() {
	logs := map[raft.NodeID][]raft.Entry{}
	for _, id := range c.IDs {
		s := c.stores[id]
		logs[id], _ = s.Entries(1, s.LastIndex()+1)
	}
	for i, a := range c.IDs {
		for _, b := range c.IDs[i+1:] {
			la, lb := logs[a], logs[b]
			n := min(len(la), len(lb))
			hi := -1 // highest position with equal terms
			for k := n - 1; k >= 0; k-- {
				if la[k].Term == lb[k].Term {
					hi = k
					break
				}
			}
			for k := 0; k <= hi; k++ {
				if !sameEntry(la[k], lb[k]) {
					c.fatalf("log matching: %s and %s agree on term at index %d but differ at %d: %s vs %s",
						a, b, hi+1, k+1, entryString(la[k]), entryString(lb[k]))
				}
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Queries

// Leader returns the live leader with the highest term, if any.
func (c *Cluster) Leader() (raft.NodeID, bool) {
	var best raft.NodeID
	var bestTerm uint64
	for _, id := range c.IDs {
		if core := c.cores[id]; core != nil {
			if st := core.Status(); st.Role == raft.Leader && st.Term >= bestTerm {
				best, bestTerm = id, st.Term
			}
		}
	}
	return best, best != raft.None
}

// StableLeader returns a leader that a majority of the cluster (itself
// included) currently follows in its term.
func (c *Cluster) StableLeader() (raft.NodeID, bool) {
	l, ok := c.Leader()
	if !ok {
		return raft.None, false
	}
	term := c.cores[l].Status().Term
	n := 0
	for _, id := range c.IDs {
		if core := c.cores[id]; core != nil {
			if st := core.Status(); st.Term == term && st.Leader == l {
				n++
			}
		}
	}
	return l, n >= len(c.IDs)/2+1
}

// MaxTerm is the highest term of any node (crashed included).
func (c *Cluster) MaxTerm() uint64 {
	var t uint64
	for _, id := range c.IDs {
		hs, _ := c.stores[id].InitialState()
		t = max(t, hs.Term)
	}
	return t
}

// ---------------------------------------------------------------------------
// Tracing and failure

func (c *Cluster) tracef(format string, args ...any) {
	c.trace[c.traceNext%traceLen] = fmt.Sprintf("[%6d] ", c.now) + fmt.Sprintf(format, args...)
	c.traceNext++
}

func (c *Cluster) dumpTrace() string {
	var b strings.Builder
	start := max(0, c.traceNext-traceLen)
	for i := start; i < c.traceNext; i++ {
		b.WriteString(c.trace[i%traceLen])
		b.WriteByte('\n')
	}
	return b.String()
}

func (c *Cluster) fatalf(format string, args ...any) {
	c.t.Helper()
	c.t.Fatalf("seed %d, t=%d: %s\nreproduce with RAFT_SIM_SEED=%d\nrecent events:\n%s",
		c.seed, c.now, fmt.Sprintf(format, args...), c.seed, c.dumpTrace())
}

// Fatalf fails the test with the seed and event trace attached.
func (c *Cluster) Fatalf(format string, args ...any) {
	c.t.Helper()
	c.fatalf(format, args...)
}

func sameEntry(a, b raft.Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && a.Type == b.Type && string(a.Data) == string(b.Data)
}

func entryString(e raft.Entry) string {
	if e.Type == raft.EntryNoOp {
		return fmt.Sprintf("%d@t%d(noop)", e.Index, e.Term)
	}
	return fmt.Sprintf("%d@t%d(%q)", e.Index, e.Term, e.Data)
}

func msgDetail(m raft.Message) string {
	switch m.Type {
	case raft.MsgVote:
		return fmt.Sprintf("last=%d@t%d", m.LastLogIndex, m.LastLogTerm)
	case raft.MsgVoteResp:
		return fmt.Sprintf("granted=%v", m.Success)
	case raft.MsgAppend:
		return fmt.Sprintf("prev=%d@t%d n=%d commit=%d", m.PrevLogIndex, m.PrevLogTerm, len(m.Entries), m.LeaderCommit)
	case raft.MsgAppendResp:
		return fmt.Sprintf("ok=%v match=%d prev=%d conflict=%d@t%d", m.Success, m.MatchIndex,
			m.PrevLogIndex, m.ConflictIndex, m.ConflictTerm)
	}
	return ""
}

// ---------------------------------------------------------------------------
// Message queue (min-heap by delivery time, random tiebreak)

type flight struct {
	at  int64
	tie uint64
	m   raft.Message
}

type msgQueue []*flight

func (q msgQueue) Len() int { return len(q) }
func (q msgQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].tie < q[j].tie
}
func (q msgQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *msgQueue) Push(x any)   { *q = append(*q, x.(*flight)) }
func (q *msgQueue) Pop() any {
	old := *q
	f := old[len(old)-1]
	*q = old[:len(old)-1]
	return f
}

// ---------------------------------------------------------------------------
// Client operations

// Propose submits data to the current leader (as returned by Leader). It
// reports the leader used and the entry's index and term, or ok=false if
// there is no leader. A proposal may still be lost if leadership changes.
func (c *Cluster) Propose(data []byte) (leader raft.NodeID, index, term uint64, ok bool) {
	l, ok := c.Leader()
	if !ok {
		return raft.None, 0, 0, false
	}
	index, term, err := c.cores[l].Propose(data)
	if err != nil {
		c.fatalf("%s Propose: %v", l, err)
	}
	c.tracef("PROPOSE %q at %s -> %d@t%d", data, l, index, term)
	c.afterEvent(l)
	return l, index, term, true
}

// Applied returns the index id has applied up to since it last started.
func (c *Cluster) Applied(id raft.NodeID) uint64 { return c.applied[id] }

// IsCommitted reports whether the entry index@term has been applied by any
// node, i.e. is known committed.
func (c *Cluster) IsCommitted(index, term uint64) bool {
	return index >= 1 && index <= uint64(len(c.committed)) && c.committed[index-1].Term == term
}

// AllApplied reports whether every live node has applied every entry
// committed so far, and at least upTo.
func (c *Cluster) AllApplied(upTo uint64) bool {
	n := max(upTo, uint64(len(c.committed)))
	for _, id := range c.IDs {
		if c.cores[id] != nil && c.applied[id] < n {
			return false
		}
	}
	return true
}

// CheckLogsIdentical fails unless every node's log is identical.
func (c *Cluster) CheckLogsIdentical() {
	ref, _ := c.stores[c.IDs[0]].Entries(1, c.stores[c.IDs[0]].LastIndex()+1)
	for _, id := range c.IDs[1:] {
		s := c.stores[id]
		got, _ := s.Entries(1, s.LastIndex()+1)
		if len(got) != len(ref) {
			c.fatalf("logs differ: %s has %d entries, %s has %d", c.IDs[0], len(ref), id, len(got))
		}
		for i := range got {
			if !sameEntry(got[i], ref[i]) {
				c.fatalf("logs differ at %d: %s has %s, %s has %s", i+1,
					c.IDs[0], entryString(ref[i]), id, entryString(got[i]))
			}
		}
	}
}
