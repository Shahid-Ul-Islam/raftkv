package raft_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"raftkv/internal/sim"
	"raftkv/raft"
)

// ---------------------------------------------------------------------------
// A tiny synchronous message pump for hand-built scenarios.

type pump struct {
	t      *testing.T
	cores  map[raft.NodeID]*raft.Core
	stores map[raft.NodeID]*raft.MemoryStorage
	// filter may rewrite a message or drop it (ok=false). nil: deliver all.
	filter func(m raft.Message) (raft.Message, bool)
	// seen records every message delivered.
	seen []raft.Message
}

func newPump(t *testing.T, logs map[raft.NodeID][]uint64, terms map[raft.NodeID]uint64, maxEnts int) *pump {
	p := &pump{t: t, cores: map[raft.NodeID]*raft.Core{}, stores: map[raft.NodeID]*raft.MemoryStorage{}}
	var ids []raft.NodeID
	for id := range logs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		s := raft.NewMemoryStorage()
		s.Append(logOf(logs[id]...))
		s.SetHardState(raft.HardState{Term: terms[id]})
		p.stores[id] = s
		c, err := raft.NewCore(raft.Config{ID: id, Peers: ids, Storage: s, ElectionTick: 10,
			MaxEntriesPerMsg: maxEnts, Rand: rand.New(rand.NewPCG(1, 1))})
		if err != nil {
			t.Fatal(err)
		}
		p.cores[id] = c
	}
	return p
}

// logOf builds a log whose entry i+1 has term terms[i].
func logOf(terms ...uint64) []raft.Entry {
	out := make([]raft.Entry, len(terms))
	for i, term := range terms {
		out[i] = raft.Entry{Index: uint64(i + 1), Term: term, Data: []byte(fmt.Sprintf("%d@%d", i+1, term))}
	}
	return out
}

func termsOf(s *raft.MemoryStorage) []uint64 {
	ents, _ := s.Entries(1, s.LastIndex()+1)
	out := make([]uint64, len(ents))
	for i, e := range ents {
		out[i] = e.Term
	}
	return out
}

// run delivers messages, FIFO, until none are left.
func (p *pump) run() {
	var q []raft.Message
	collect := func() {
		ids := make([]raft.NodeID, 0, len(p.cores))
		for id := range p.cores {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			q = append(q, p.cores[id].Messages()...)
		}
	}
	collect()
	for steps := 0; len(q) > 0; steps++ {
		if steps > 10000 {
			p.t.Fatal("pump did not quiesce")
		}
		m := q[0]
		q = q[1:]
		if p.filter != nil {
			var ok bool
			if m, ok = p.filter(m); !ok {
				continue
			}
		}
		p.seen = append(p.seen, m)
		if err := p.cores[m.To].Step(m); err != nil {
			p.t.Fatal(err)
		}
		collect()
	}
}

func (p *pump) tick(id raft.NodeID) {
	if err := p.cores[id].Tick(); err != nil {
		p.t.Fatal(err)
	}
	p.run()
}

// elect ticks id until it is leader.
func (p *pump) elect(id raft.NodeID) {
	for i := 0; i < 100 && p.cores[id].Status().Role != raft.Leader; i++ {
		p.tick(id)
	}
	if p.cores[id].Status().Role != raft.Leader {
		p.t.Fatalf("%s did not become leader: %+v", id, p.cores[id].Status())
	}
}

// ---------------------------------------------------------------------------
// Receiver-side AppendEntries

func appendMsg(term, prevIdx, prevTerm, commit uint64, ents ...raft.Entry) raft.Message {
	return raft.Message{Type: raft.MsgAppend, From: "n2", To: "n1", Term: term,
		PrevLogIndex: prevIdx, PrevLogTerm: prevTerm, LeaderCommit: commit, Entries: ents}
}

func followerWithLog(t *testing.T, term uint64, terms ...uint64) (*raft.Core, *raft.MemoryStorage) {
	s := raft.NewMemoryStorage()
	s.Append(logOf(terms...))
	s.SetHardState(raft.HardState{Term: term})
	return newCore(t, "n1", peers3, s), s
}

func TestAppendConsistencyCheck(t *testing.T) {
	c, _ := followerWithLog(t, 3, 1, 1, 2, 2, 2)

	// Log too short: hint is our last index + 1, no term.
	r := onlyMsg(t, step(t, c, appendMsg(3, 9, 3, 0)))
	if r.Success || r.ConflictTerm != 0 || r.ConflictIndex != 6 || r.PrevLogIndex != 9 {
		t.Fatalf("short log: %+v", r)
	}
	// Term mismatch at 5: report term 2 and where it starts (index 3).
	r = onlyMsg(t, step(t, c, appendMsg(3, 5, 3, 0)))
	if r.Success || r.ConflictTerm != 2 || r.ConflictIndex != 3 {
		t.Fatalf("term mismatch: %+v", r)
	}
	// Match at 5: success, MatchIndex 5.
	r = onlyMsg(t, step(t, c, appendMsg(3, 5, 2, 0)))
	if !r.Success || r.MatchIndex != 5 {
		t.Fatalf("match: %+v", r)
	}
	// prev = 0 always matches.
	r = onlyMsg(t, step(t, c, appendMsg(3, 0, 0, 0)))
	if !r.Success || r.MatchIndex != 0 {
		t.Fatalf("prev 0: %+v", r)
	}
}

func TestAppendTruncatesOnlyConflicts(t *testing.T) {
	c, s := followerWithLog(t, 3, 1, 1, 2, 2, 2)
	// A stale message repeating a prefix must not truncate anything.
	step(t, c, appendMsg(3, 1, 1, 0, logOf(1, 1)[1]))
	if got := termsOf(s); !slices.Equal(got, []uint64{1, 1, 2, 2, 2}) {
		t.Fatalf("stale append changed log: %v", got)
	}
	// A conflicting entry at 4 replaces 4 and 5.
	e := raft.Entry{Index: 4, Term: 3, Data: []byte("new")}
	r := onlyMsg(t, step(t, c, appendMsg(3, 3, 2, 0, e)))
	if !r.Success || r.MatchIndex != 4 {
		t.Fatalf("reply %+v", r)
	}
	if got := termsOf(s); !slices.Equal(got, []uint64{1, 1, 2, 3}) {
		t.Fatalf("after conflict: %v", got)
	}
}

func TestFollowerCommitBoundedByVerifiedEntries(t *testing.T) {
	// Our log has entries 2..3 from term 1 that the leader has not vouched
	// for. Its commit index of 3 must only commit up to what it sent.
	c, _ := followerWithLog(t, 2, 1, 1, 1)
	step(t, c, appendMsg(2, 1, 1, 3))
	if got := c.Status().Commit; got != 1 {
		t.Fatalf("commit = %d, want 1", got)
	}
	// Commit never goes backwards on a stale message.
	step(t, c, appendMsg(2, 3, 1, 3))
	step(t, c, appendMsg(2, 1, 1, 0))
	if got := c.Status().Commit; got != 3 {
		t.Fatalf("commit = %d, want 3", got)
	}
}

// ---------------------------------------------------------------------------
// Figure 7: a new leader brings followers with every kind of divergent log
// into agreement, using fast backtracking.

func TestFigure7(t *testing.T) {
	leaderLog := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	cases := []struct {
		name      string
		log       []uint64
		maxReject int // rejections allowed with fast backtracking
	}{
		{"a: missing one entry", []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6}, 1},
		{"b: missing many entries", []uint64{1, 1, 1, 4}, 1},
		{"c: one extra uncommitted entry", []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6}, 1},
		{"d: extra entries from term 7", []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7}, 1},
		{"e: missing and extra term 4 entries", []uint64{1, 1, 1, 4, 4, 4, 4}, 2},
		{"f: terms 2 and 3 the leader never saw", []uint64{1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// n1 is the leader. n2 has the leader's log and votes for it;
			// n3 is the follower under test.
			last := func(l []uint64) uint64 { return l[len(l)-1] }
			p := newPump(t,
				map[raft.NodeID][]uint64{"n1": leaderLog, "n2": leaderLog, "n3": tc.log},
				map[raft.NodeID]uint64{"n1": 7, "n2": 7, "n3": max(last(tc.log), 6)}, 0)
			p.elect("n1")
			for i := 0; i < 3; i++ {
				p.tick("n1") // heartbeats finish the repair
			}
			want := append(slices.Clone(leaderLog), 8) // + the term-8 no-op
			if got := termsOf(p.stores["n3"]); !slices.Equal(got, want) {
				t.Fatalf("follower log %v, want %v", got, want)
			}
			rejects := 0
			for _, m := range p.seen {
				if m.Type == raft.MsgAppendResp && m.From == "n3" && !m.Success && m.Term == 8 {
					rejects++
				}
			}
			if rejects > tc.maxReject {
				t.Fatalf("%d rejections, want <= %d (fast backtracking)", rejects, tc.maxReject)
			}
			if c := p.cores["n3"].Status().Commit; c != uint64(len(want)) {
				t.Fatalf("follower commit %d, want %d", c, len(want))
			}
		})
	}
}

func TestBacktrackingIsPerTermNotPerEntry(t *testing.T) {
	// The follower has 50 entries from a term the leader never saw. Naive
	// backtracking would need 50 round trips; with hints it needs one.
	stale := []uint64{1}
	for i := 0; i < 50; i++ {
		stale = append(stale, 2)
	}
	leader := []uint64{1, 3}
	p := newPump(t,
		map[raft.NodeID][]uint64{"n1": leader, "n2": leader, "n3": stale},
		map[raft.NodeID]uint64{"n1": 3, "n2": 3, "n3": 2}, 0)
	p.elect("n1")
	p.tick("n1")
	rejects := 0
	for _, m := range p.seen {
		if m.Type == raft.MsgAppendResp && m.From == "n3" && !m.Success && m.Term == 4 {
			rejects++
		}
	}
	if got := termsOf(p.stores["n3"]); !slices.Equal(got, []uint64{1, 3, 4}) {
		t.Fatalf("follower log %v", got)
	}
	if rejects > 1 {
		t.Fatalf("%d rejections", rejects)
	}
}

// ---------------------------------------------------------------------------
// Figure 8: a leader must not commit an entry from an earlier term just
// because a majority stores it.

func TestFigure8NoCommitOfPreviousTermByCounting(t *testing.T) {
	// n1 was leader in term 2 and wrote entry 2@2 only to itself. Now it
	// is elected in term 4 (n2..n5 have only entry 1).
	logs := map[raft.NodeID][]uint64{
		"n1": {1, 2}, "n2": {1}, "n3": {1}, "n4": {1}, "n5": {1},
	}
	terms := map[raft.NodeID]uint64{"n1": 3, "n2": 3, "n3": 3, "n4": 3, "n5": 3}
	p := newPump(t, logs, terms, 1) // one entry per message
	// Let entry 2 through but strip the term-4 no-op (index 3) from every
	// message, so it never leaves the leader.
	p.filter = func(m raft.Message) (raft.Message, bool) {
		var keep []raft.Entry
		for _, e := range m.Entries {
			if e.Index < 3 {
				keep = append(keep, e)
			}
		}
		m.Entries = keep
		return m, true
	}
	p.elect("n1")
	for i := 0; i < 3; i++ {
		p.tick("n1")
	}
	stored := 0
	for _, id := range []raft.NodeID{"n1", "n2", "n3", "n4", "n5"} {
		if p.stores[id].LastIndex() >= 2 {
			stored++
		}
	}
	if stored < 3 {
		t.Fatalf("setup: entry 2 only on %d nodes", stored)
	}
	if c := p.cores["n1"].Status().Commit; c != 0 {
		t.Fatalf("leader committed index %d from an old term by counting replicas", c)
	}
	// Once the term-4 entry reaches a majority, both commit.
	p.filter = nil
	p.tick("n1")
	if c := p.cores["n1"].Status().Commit; c != 3 {
		t.Fatalf("commit = %d, want 3", c)
	}
}

func TestProposeOnFollowerFails(t *testing.T) {
	c := newCore(t, "n1", peers3, raft.NewMemoryStorage())
	if _, _, err := c.Propose([]byte("x")); err != raft.ErrNotLeader {
		t.Fatalf("err = %v", err)
	}
}

func TestSingleNodeCommitsImmediately(t *testing.T) {
	c := newCore(t, "n1", []raft.NodeID{"n1"}, raft.NewMemoryStorage())
	tickUntil(t, c, 30, func() bool { return c.Status().Role == raft.Leader })
	idx, term, err := c.Propose([]byte("a"), []byte("b"))
	if err != nil || idx != 2 || term != 1 {
		t.Fatalf("Propose = %d, %d, %v", idx, term, err)
	}
	ents, _ := c.CommittedEntries(0)
	if len(ents) != 3 || ents[0].Type != raft.EntryNoOp || string(ents[2].Data) != "b" {
		t.Fatalf("committed %v", ents)
	}
}

// ---------------------------------------------------------------------------
// Simulated clusters

func TestReplicationNoFaults(t *testing.T) {
	sim.Seeds(t, func(t *testing.T, seed uint64) {
		c := sim.New(t, seed, sim.Options{N: 5})
		if !c.RunUntil(100, func() bool { _, ok := c.StableLeader(); return ok }) {
			c.Fatalf("no leader")
		}
		var last uint64
		for i := 0; i < 200; i++ {
			_, idx, _, ok := c.Propose([]byte(fmt.Sprintf("v%d", i)))
			if !ok {
				c.Fatalf("lost leader without faults")
			}
			last = idx
			c.Step()
		}
		if !c.RunUntil(100, func() bool { return c.AllApplied(last) }) {
			c.Fatalf("not all nodes applied %d", last)
		}
		c.RunTicks(5)
		c.CheckLogsIdentical()
	})
}

// TestReplicationRandomFaults is the main randomized test: proposals keep
// arriving while nodes crash, restart and get partitioned and messages are
// lost, delayed and reordered. The simulator checks Election Safety, Leader
// Completeness and State Machine Safety after every event. At the end all
// faults are healed and every node must converge to the same log, which
// contains every entry that was ever reported committed.
func TestReplicationRandomFaults(t *testing.T) {
	for _, n := range []int{3, 5} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			sim.Seeds(t, func(t *testing.T, seed uint64) {
				runRandomReplication(t, seed, sim.Options{N: n})
			})
		})
	}
}

func TestReplicationRandomFaultsSmallBatches(t *testing.T) {
	// One entry per message exercises pipelining and backtracking harder.
	sim.Seeds(t, func(t *testing.T, seed uint64) {
		runRandomReplication(t, seed, sim.Options{N: 5, MaxEntriesPerMsg: 1, MaxDelay: 25})
	})
}

func runRandomReplication(t *testing.T, seed uint64, opts sim.Options) {
	c := sim.New(t, seed, opts)
	r := rand.New(rand.NewPCG(seed, 7))
	next := 0
	propose := func() {
		if _, _, _, ok := c.Propose([]byte(fmt.Sprintf("v%d", next))); ok {
			next++
		}
	}
	// Interleave faults with a steady trickle of proposals.
	for round := 0; round < 40; round++ {
		randomFaults(c, r, 10)
		for i := 0; i < 1+r.IntN(5); i++ {
			propose()
			c.Step()
		}
		if round%10 == 0 {
			c.CheckLogMatching()
		}
	}
	healAll(c)
	if !c.RunUntil(300, func() bool { _, ok := c.StableLeader(); return ok }) {
		c.Fatalf("no stable leader after healing")
	}
	// A final entry, which must commit and reach everyone. Like a real
	// client, retry if it is lost to a leadership change (nodes returning
	// from partitions with higher terms can still force elections).
	committed := false
	var idx uint64
	for attempt := 0; attempt < 10 && !committed; attempt++ {
		var term uint64
		var ok bool
		c.RunUntil(300, func() bool { _, ok = c.StableLeader(); return ok })
		if _, idx, term, ok = c.Propose([]byte("final")); !ok {
			continue
		}
		committed = c.RunUntil(100, func() bool { return c.IsCommitted(idx, term) })
	}
	if !committed {
		c.Fatalf("final entry never committed after 10 attempts")
	}
	if !c.RunUntil(300, func() bool { return c.AllApplied(idx) }) {
		c.Fatalf("final entry %d not applied everywhere", idx)
	}
	c.RunTicks(5)
	c.CheckLogMatching()
	c.CheckLogsIdentical()
	t.Logf("stats: committed=%d elections=%d max_term=%d crashes=%d sent=%d dropped=%d",
		len(c.Committed()), c.Stats.Elections, c.MaxTerm(), c.Stats.Crashes, c.Stats.Sent, c.Stats.Dropped)
	if len(c.Committed()) < 2 {
		c.Fatalf("too little got committed: %d", len(c.Committed()))
	}
}

func TestRestartWholeCluster(t *testing.T) {
	sim.Seeds(t, func(t *testing.T, seed uint64) {
		c := sim.New(t, seed, sim.Options{N: 3})
		c.RunUntil(100, func() bool { _, ok := c.StableLeader(); return ok })
		var idx, term uint64
		for i := 0; i < 20; i++ {
			_, idx, term, _ = c.Propose([]byte(fmt.Sprintf("v%d", i)))
			c.Step()
		}
		if !c.RunUntil(100, func() bool { return c.IsCommitted(idx, term) }) {
			c.Fatalf("not committed")
		}
		before := len(c.Committed())
		for _, id := range c.IDs {
			c.Crash(id)
		}
		c.RunTicks(10)
		for _, id := range c.IDs {
			c.Restart(id)
		}
		// After restart every node re-applies from index 1; the simulator
		// checks each re-applied entry against what was committed before.
		if !c.RunUntil(300, func() bool { return c.AllApplied(uint64(before)) }) {
			c.Fatalf("committed entries not re-applied after full restart")
		}
	})
}

// TestLostTailIsResentOnHeartbeat: the only message carrying a new entry to
// one follower is lost and no further proposals arrive. The next heartbeat
// must get the entry to it.
func TestLostTailIsResentOnHeartbeat(t *testing.T) {
	p := newPump(t,
		map[raft.NodeID][]uint64{"n1": {}, "n2": {}, "n3": {}},
		map[raft.NodeID]uint64{}, 0)
	p.elect("n1")
	p.tick("n1") // n2, n3 acknowledge the no-op and switch to pipelining
	dropped := 0
	p.filter = func(m raft.Message) (raft.Message, bool) {
		if m.To == "n2" && len(m.Entries) > 0 && dropped == 0 {
			dropped++
			return m, false
		}
		return m, true
	}
	idx, _, err := p.cores["n1"].Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	p.run()
	if dropped != 1 || p.stores["n2"].LastIndex() >= idx {
		t.Fatalf("setup: dropped=%d n2 last=%d", dropped, p.stores["n2"].LastIndex())
	}
	p.tick("n1")
	p.tick("n1")
	if p.stores["n2"].LastIndex() != idx || p.cores["n2"].Status().Commit != idx {
		t.Fatalf("n2 last=%d commit=%d, want %d", p.stores["n2"].LastIndex(), p.cores["n2"].Status().Commit, idx)
	}
}

// TestFollowerCatchesUpAfterLongPartition isolates one follower while the
// rest of the cluster commits thousands of entries, then heals the
// partition. The follower has been campaigning in the meantime, so it comes
// back with a much higher term and forces an election (no pre-vote); it
// cannot win with its short log. It must end up with the full log.
func TestFollowerCatchesUpAfterLongPartition(t *testing.T) {
	sim.Seeds(t, func(t *testing.T, seed uint64) {
		c := sim.New(t, seed, sim.Options{N: 3, MaxEntriesPerMsg: 16})
		if !c.RunUntil(100, func() bool { _, ok := c.StableLeader(); return ok }) {
			c.Fatalf("no leader")
		}
		l, _ := c.StableLeader()
		var lagger raft.NodeID
		for _, id := range c.IDs {
			if id != l {
				lagger = id
				break
			}
		}
		c.Isolate(lagger)
		const total = 3000
		for i := 0; i < total; {
			if _, _, _, ok := c.Propose([]byte(fmt.Sprintf("v%d", i))); ok {
				i++
			}
			if i%20 == 0 {
				c.Step()
			}
		}
		if !c.RunUntil(500, func() bool { return len(c.Committed()) >= total }) {
			c.Fatalf("majority did not commit while %s was isolated", lagger)
		}
		c.RunTicks(200) // long enough for the isolated node to campaign repeatedly
		behind := c.Storage(lagger).LastIndex()
		if c.Core(lagger).Status().Term <= c.Core(l).Status().Term {
			c.Fatalf("setup: isolated node's term %d did not overtake the leader's %d",
				c.Core(lagger).Status().Term, c.Core(l).Status().Term)
		}
		termBefore := c.Core(lagger).Status().Term
		c.Heal()
		start := c.Now()
		// 400 ticks: over 1000 seeds catch-up took 85-172 ticks (median
		// 103); backing up one entry per rejection instead of using the
		// conflict hints takes ~1030, so this also guards fast backtracking.
		if !c.RunUntil(400, func() bool {
			st := c.Core(lagger).Status()
			return c.AllApplied(0) && st.Commit == uint64(len(c.Committed()))
		}) {
			c.Fatalf("%s did not catch up: last=%d applied=%d committed=%d",
				lagger, c.Storage(lagger).LastIndex(), c.Applied(lagger), len(c.Committed()))
		}
		c.RunTicks(5)
		c.CheckLogsIdentical()
		if seed <= 3 {
			t.Logf("seed %d: %s was %d entries behind with term %d (cluster at %d); caught up in %d ticks",
				seed, lagger, len(c.Committed())-int(behind), termBefore,
				c.Core(l).Status().Term, (c.Now()-start)/10)
		}
	})
}
