package raft

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
)

// Config configures a Core.
type Config struct {
	ID    NodeID
	Peers []NodeID // all cluster members, including ID

	// ElectionTick is the minimum election timeout in ticks. Each timeout
	// is drawn uniformly from [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is the leader's heartbeat interval in ticks. It must be
	// well below ElectionTick.
	HeartbeatTick int
	// MaxEntriesPerMsg caps the entries in one AppendEntries message.
	MaxEntriesPerMsg int

	Storage Storage
	// Rand drives election timeouts. Tests pass a seeded source for
	// reproducibility. If nil, a randomly seeded source is used.
	Rand *rand.Rand
	// Logger receives structured logs. If nil, logs are discarded.
	Logger *slog.Logger
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("raft: config has empty ID")
	}
	if !slices.Contains(c.Peers, c.ID) {
		return fmt.Errorf("raft: peers %v do not include self %q", c.Peers, c.ID)
	}
	if c.Storage == nil {
		return errors.New("raft: config has no Storage")
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 1
	}
	if c.HeartbeatTick >= c.ElectionTick {
		return fmt.Errorf("raft: HeartbeatTick %d must be below ElectionTick %d",
			c.HeartbeatTick, c.ElectionTick)
	}
	if c.MaxEntriesPerMsg == 0 {
		c.MaxEntriesPerMsg = 64
	}
	if c.Rand == nil {
		c.Rand = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return nil
}

// Status is a snapshot of a Core's state, for logging, tests and clients.
type Status struct {
	ID        NodeID
	Term      uint64
	VotedFor  NodeID
	Role      Role
	Leader    NodeID
	Commit    uint64
	Applied   uint64
	LastIndex uint64
}

// Core is the deterministic Raft state machine for one node.
//
// Core is not safe for concurrent use. Inputs are Tick, Step and Propose;
// outputs are drained with Messages and CommittedEntries. Every public
// method that changes durable state writes it to Storage before returning,
// so messages drained afterwards never get ahead of what is on disk.
//
// A Storage error is fatal: the method returns it and the Core must not be
// used again (the node should stop; restarting it from disk is safe).
type Core struct {
	id      NodeID
	peers   []NodeID // all members, sorted, including id
	quorum  int
	cfg     Config
	storage Storage
	rng     *rand.Rand
	logger  *slog.Logger

	// Persistent state (Figure 2). persisted is what Storage holds.
	term      uint64
	votedFor  NodeID
	persisted HardState

	// Volatile state.
	role    Role
	leader  NodeID
	commit  uint64
	applied uint64

	electionElapsed  int
	electionTimeout  int // randomized
	heartbeatElapsed int
	votes            map[NodeID]bool
	progress         map[NodeID]*progress // leader only

	msgs   []Message
	broken error
}

// progress is the leader's view of one follower (nextIndex/matchIndex).
//
// While probing, the leader does not know where the follower's log matches
// its own: it sends one AppendEntries at a time (on heartbeats and replies)
// and moves next back on each rejection. Once an AppendEntries succeeds it
// switches to pipelining: next is advanced optimistically as entries are
// sent, so new entries go out without waiting for acknowledgements.
type progress struct {
	next    uint64
	match   uint64
	probing bool
	hbMatch uint64 // match as of the previous heartbeat
}

// storageError wraps a Storage failure so it can unwind out of deep
// helpers; public methods recover it and return the underlying error.
type storageError struct{ err error }

// NewCore creates a Core from the state in cfg.Storage. It starts as a
// follower, as on every boot (Figure 2: volatile state is reinitialised).
func NewCore(cfg Config) (*Core, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	hs, err := cfg.Storage.InitialState()
	if err != nil {
		return nil, err
	}
	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)
	peers = slices.Compact(peers)
	c := &Core{
		id:        cfg.ID,
		peers:     peers,
		quorum:    len(peers)/2 + 1,
		cfg:       cfg,
		storage:   cfg.Storage,
		rng:       cfg.Rand,
		logger:    cfg.Logger,
		term:      hs.Term,
		votedFor:  hs.VotedFor,
		persisted: hs,
		role:      Follower,
	}
	c.resetElectionTimer()
	c.logInfo("node started", "last_index", c.lastIndex(), "voted_for", string(c.votedFor))
	return c, nil
}

// ---------------------------------------------------------------------------
// Public API

// Status returns a snapshot of the node's state.
func (c *Core) Status() Status {
	return Status{
		ID:        c.id,
		Term:      c.term,
		VotedFor:  c.votedFor,
		Role:      c.role,
		Leader:    c.leader,
		Commit:    c.commit,
		Applied:   c.applied,
		LastIndex: c.storage.LastIndex(),
	}
}

// Messages drains and returns the messages queued for sending.
func (c *Core) Messages() []Message {
	m := c.msgs
	c.msgs = nil
	return m
}

// CommittedEntries returns up to max committed entries that have not been
// returned before (all of them if max <= 0), in log order, and marks them
// applied. The caller must apply them to its state machine in this order.
func (c *Core) CommittedEntries(max int) ([]Entry, error) {
	if c.broken != nil {
		return nil, c.broken
	}
	if c.applied >= c.commit {
		return nil, nil
	}
	hi := c.commit
	if max > 0 {
		hi = min(hi, c.applied+uint64(max))
	}
	ents, err := c.storage.Entries(c.applied+1, hi+1)
	if err != nil {
		c.fail(err)
		return nil, c.broken
	}
	c.applied = hi
	return ents, nil
}

// ErrNotLeader is returned by Propose on a node that is not the leader.
// Status().Leader names the leader if this node knows it.
var ErrNotLeader = errors.New("raft: not the leader")

// Propose appends commands to the leader's log and starts replicating them.
// It returns the index and term of the first new entry; the commands are
// committed once CommittedEntries returns entries at those indexes with
// that term. If a different entry shows up at an index (a new leader
// overwrote it), the command was lost and the client should retry.
func (c *Core) Propose(data ...[]byte) (index, term uint64, err error) {
	defer c.guard(&err)
	if c.broken != nil {
		return 0, 0, c.broken
	}
	if c.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if len(data) == 0 {
		return 0, 0, errors.New("raft: empty proposal")
	}
	first := c.lastIndex() + 1
	ents := make([]Entry, len(data))
	for i, d := range data {
		ents[i] = Entry{Index: first + uint64(i), Term: c.term, Type: EntryNormal, Data: d}
	}
	c.appendLeader(ents)
	return first, c.term, nil
}

// Tick advances logical time by one tick.
func (c *Core) Tick() (err error) {
	defer c.guard(&err)
	if c.role == Leader {
		c.heartbeatElapsed++
		if c.heartbeatElapsed >= c.cfg.HeartbeatTick {
			c.heartbeatElapsed = 0
			c.heartbeat()
		}
		return nil
	}
	c.electionElapsed++
	if c.electionElapsed >= c.electionTimeout {
		c.campaign()
	}
	return nil
}

// Step processes one incoming message.
func (c *Core) Step(m Message) (err error) {
	defer c.guard(&err)
	if m.To != c.id || !c.isPeer(m.From) || m.From == c.id {
		return nil // misrouted or from a stranger: ignore
	}

	switch {
	case m.Term > c.term:
		// Any message from a newer term: adopt it and become a follower
		// (Figure 2, "Rules for Servers"). The sender is only known to be
		// leader if this is an AppendEntries.
		leader := None
		if m.Type == MsgAppend {
			leader = m.From
		}
		c.becomeFollower(m.Term, leader)
	case m.Term < c.term:
		// Stale sender. Reply to requests with our term so it steps down;
		// drop stale replies.
		switch m.Type {
		case MsgVote:
			c.send(Message{Type: MsgVoteResp, To: m.From, Success: false})
		case MsgAppend:
			c.send(Message{Type: MsgAppendResp, To: m.From, Success: false,
				PrevLogIndex: m.PrevLogIndex})
		}
		return nil
	}

	switch m.Type {
	case MsgVote:
		c.handleVote(m)
	case MsgVoteResp:
		c.handleVoteResp(m)
	case MsgAppend:
		c.handleAppend(m)
	case MsgAppendResp:
		c.handleAppendResp(m)
	}
	return nil
}

// guard runs at the end of every public method that may change state. It
// converts storage panics into errors and persists HardState if it changed,
// before any queued message can be drained.
func (c *Core) guard(errp *error) {
	if r := recover(); r != nil {
		se, ok := r.(storageError)
		if !ok {
			panic(r)
		}
		c.fail(se.err)
	}
	if c.broken == nil {
		hs := HardState{Term: c.term, VotedFor: c.votedFor}
		if hs != c.persisted {
			if err := c.storage.SetHardState(hs); err != nil {
				c.fail(err)
			} else {
				c.persisted = hs
			}
		}
	}
	if c.broken != nil {
		c.msgs = nil // nothing may be sent that disk does not back
		*errp = c.broken
	}
}

func (c *Core) fail(err error) {
	if c.broken == nil {
		c.broken = fmt.Errorf("raft: storage failure: %w", err)
		c.logger.Error("storage failure, node must stop", "node", string(c.id), "err", err)
	}
}

// ---------------------------------------------------------------------------
// Elections (§5.2)

func (c *Core) resetElectionTimer() {
	c.electionElapsed = 0
	c.electionTimeout = c.cfg.ElectionTick + c.rng.IntN(c.cfg.ElectionTick)
}

func (c *Core) becomeFollower(term uint64, leader NodeID) {
	if term > c.term {
		c.term = term
		c.votedFor = None
	}
	changed := c.role != Follower || c.leader != leader
	c.role = Follower
	c.leader = leader
	c.progress = nil
	c.votes = nil
	c.resetElectionTimer()
	if changed {
		c.logInfo("became follower", "leader", string(leader))
	}
}

func (c *Core) campaign() {
	c.term++
	c.role = Candidate
	c.leader = None
	c.votedFor = c.id
	c.votes = map[NodeID]bool{c.id: true}
	c.resetElectionTimer()
	c.logInfo("starting election")
	if c.countVotes() >= c.quorum {
		c.becomeLeader() // single-node cluster
		return
	}
	lastIndex, lastTerm := c.lastIndex(), c.lastTerm()
	for _, p := range c.peers {
		if p != c.id {
			c.send(Message{Type: MsgVote, To: p, LastLogIndex: lastIndex, LastLogTerm: lastTerm})
		}
	}
}

func (c *Core) handleVote(m Message) {
	// §5.4.1: grant only if the candidate's log is at least as up to date.
	lastIndex, lastTerm := c.lastIndex(), c.lastTerm()
	upToDate := m.LastLogTerm > lastTerm ||
		(m.LastLogTerm == lastTerm && m.LastLogIndex >= lastIndex)
	canVote := c.votedFor == None || c.votedFor == m.From
	grant := canVote && upToDate
	if grant {
		c.votedFor = m.From // persisted by guard before the reply can be sent
		c.resetElectionTimer()
	}
	c.logDebug("vote request", "from", string(m.From), "granted", grant,
		"cand_last_index", m.LastLogIndex, "cand_last_term", m.LastLogTerm)
	c.send(Message{Type: MsgVoteResp, To: m.From, Success: grant})
}

func (c *Core) handleVoteResp(m Message) {
	if c.role != Candidate {
		return
	}
	if m.Success {
		c.votes[m.From] = true
	}
	if c.countVotes() >= c.quorum {
		c.becomeLeader()
	}
}

func (c *Core) countVotes() int {
	n := 0
	for _, granted := range c.votes {
		if granted {
			n++
		}
	}
	return n
}

func (c *Core) becomeLeader() {
	c.role = Leader
	c.leader = c.id
	c.votes = nil
	c.heartbeatElapsed = 0
	c.progress = make(map[NodeID]*progress, len(c.peers))
	last := c.lastIndex()
	for _, p := range c.peers {
		c.progress[p] = &progress{next: last + 1, probing: true}
	}
	c.logInfo("became leader", "last_index", last)
	// A no-op from the new term lets the leader commit entries from earlier
	// terms (which it may not count replicas for, Figure 8) and learn the
	// commit index promptly (§8).
	c.appendLeader([]Entry{{Index: last + 1, Term: c.term, Type: EntryNoOp}})
	c.heartbeat() // announce leadership now rather than at the next tick
}

// ---------------------------------------------------------------------------
// Log replication (§5.3)

// appendLeader durably appends entries to the leader's own log, then sends
// them to followers that are pipelining.
func (c *Core) appendLeader(ents []Entry) {
	if err := c.storage.Append(ents); err != nil {
		panic(storageError{err})
	}
	last := ents[len(ents)-1].Index
	self := c.progress[c.id]
	self.match, self.next = last, last+1
	c.maybeCommit() // single-node cluster commits immediately
	for _, p := range c.peers {
		if p != c.id && !c.progress[p].probing {
			c.sendAppend(p)
		}
	}
}

// heartbeat sends AppendEntries to every follower.
//
// Lost messages to a pipelining follower do not need special handling for
// correctness: the heartbeat carries PrevLogIndex = next-1, which a follower
// missing those entries rejects, and the leader backtracks. As a latency
// optimisation, if the follower has unacknowledged entries and acknowledged
// nothing since the previous heartbeat, next is rewound to match+1 so the
// entries are resent now instead of one rejection round trip later. A
// follower that is still acknowledging is left alone: its entries are
// probably just slow (e.g. waiting on fsync), and resending them would only
// duplicate work.
func (c *Core) heartbeat() {
	for _, p := range c.peers {
		if p == c.id {
			continue
		}
		pr := c.progress[p]
		if !pr.probing && pr.next > pr.match+1 && pr.match == pr.hbMatch {
			pr.next = pr.match + 1
		}
		pr.hbMatch = pr.match
		c.sendAppend(p)
	}
}

func (c *Core) sendAppend(to NodeID) {
	pr := c.progress[to]
	prev := pr.next - 1
	last := c.lastIndex()
	var ents []Entry
	if pr.next <= last {
		hi := min(last, prev+uint64(c.cfg.MaxEntriesPerMsg))
		var err error
		if ents, err = c.storage.Entries(pr.next, hi+1); err != nil {
			panic(storageError{err})
		}
	}
	c.send(Message{
		Type:         MsgAppend,
		To:           to,
		PrevLogIndex: prev,
		PrevLogTerm:  c.termAt(prev),
		Entries:      ents,
		LeaderCommit: c.commit,
	})
	if !pr.probing && len(ents) > 0 {
		pr.next = ents[len(ents)-1].Index + 1
	}
}

// handleAppend is the receiver side of AppendEntries (Figure 2).
func (c *Core) handleAppend(m Message) {
	if c.role == Leader {
		// Two leaders in one term would violate Election Safety.
		panic(fmt.Sprintf("raft: %s is leader in term %d and got %v", c.id, c.term, m))
	}
	if c.role == Candidate || c.leader != m.From {
		c.becomeFollower(m.Term, m.From)
	}
	c.resetElectionTimer()

	reply := Message{Type: MsgAppendResp, To: m.From, PrevLogIndex: m.PrevLogIndex}
	last := c.lastIndex()

	// Consistency check: our log must contain PrevLogIndex with PrevLogTerm.
	if m.PrevLogIndex > last {
		reply.ConflictIndex = last + 1
		c.send(reply)
		return
	}
	if t := c.termAt(m.PrevLogIndex); t != m.PrevLogTerm {
		// Report the conflicting term and where it starts in our log, so
		// the leader can skip the whole term in one round trip.
		first := m.PrevLogIndex
		for first > 1 && c.termAt(first-1) == t {
			first--
		}
		reply.ConflictTerm = t
		reply.ConflictIndex = first
		c.send(reply)
		return
	}

	// Find the first entry we do not already have. Entries we have with
	// the same term are identical (Log Matching), so they are skipped; an
	// entry with a different term starts a conflict and everything from it
	// on is replaced. A stale or duplicate message therefore never
	// truncates anything.
	for i, e := range m.Entries {
		if e.Index <= last && c.termAt(e.Index) == e.Term {
			continue
		}
		if e.Index <= c.commit {
			panic(fmt.Sprintf("raft: %s asked to overwrite committed entry %d (commit %d)",
				c.id, e.Index, c.commit))
		}
		if e.Index <= last {
			c.logInfo("truncating conflicting entries", "from", e.Index, "last_index", last)
		}
		if err := c.storage.Append(m.Entries[i:]); err != nil {
			panic(storageError{err})
		}
		break
	}

	// Only entries this message vouches for may be marked committed: our
	// log may hold stale entries beyond them.
	lastNew := m.PrevLogIndex + uint64(len(m.Entries))
	if newCommit := min(m.LeaderCommit, lastNew); newCommit > c.commit {
		c.commit = newCommit
		c.logDebug("commit advanced")
	}
	reply.Success = true
	reply.MatchIndex = lastNew
	c.send(reply)
}

func (c *Core) handleAppendResp(m Message) {
	if c.role != Leader {
		return
	}
	pr := c.progress[m.From]
	if m.Success {
		if m.MatchIndex > pr.match {
			pr.match = m.MatchIndex
			c.maybeCommit()
		}
		pr.next = max(pr.next, pr.match+1)
		pr.probing = false
		if pr.next <= c.lastIndex() {
			c.sendAppend(m.From)
		}
		return
	}

	// Rejected. A rejection at or below match is stale (the follower has
	// since matched beyond that point); ignore it.
	if m.PrevLogIndex <= pr.match {
		return
	}
	next := m.ConflictIndex
	if m.ConflictTerm != 0 {
		// If we have entries from ConflictTerm, resume right after our last
		// one; otherwise skip the follower's whole ConflictTerm.
		for i := min(m.PrevLogIndex, c.lastIndex()); i > 0; i-- {
			t := c.termAt(i)
			if t == m.ConflictTerm {
				next = i + 1
				break
			}
			if t < m.ConflictTerm {
				break
			}
		}
	}
	// Never go below match+1 or above the index that was just rejected.
	next = min(next, m.PrevLogIndex)
	next = max(next, pr.match+1)
	pr.next = min(pr.next, next)
	pr.next = max(pr.next, pr.match+1)
	pr.probing = true
	c.sendAppend(m.From)
}

// maybeCommit advances the commit index to the highest index stored on a
// majority, but only if that entry is from the current term (§5.4.2,
// Figure 8). Earlier entries are then committed indirectly.
func (c *Core) maybeCommit() {
	matches := make([]uint64, 0, len(c.peers))
	for _, p := range c.peers {
		matches = append(matches, c.progress[p].match)
	}
	slices.Sort(matches)
	n := matches[len(matches)-c.quorum] // highest index held by a quorum
	if n > c.commit && c.termAt(n) == c.term {
		c.commit = n
		c.logDebug("commit advanced")
	}
}

// ---------------------------------------------------------------------------
// Helpers

func (c *Core) send(m Message) {
	m.From = c.id
	m.Term = c.term
	c.msgs = append(c.msgs, m)
}

func (c *Core) isPeer(id NodeID) bool {
	_, ok := slices.BinarySearch(c.peers, id)
	return ok
}

func (c *Core) lastIndex() uint64 { return c.storage.LastIndex() }

func (c *Core) lastTerm() uint64 { return c.termAt(c.lastIndex()) }

// termAt returns the term of entry i, which must exist (or be 0).
func (c *Core) termAt(i uint64) uint64 {
	t, err := c.storage.Term(i)
	if err != nil {
		panic(storageError{fmt.Errorf("term of index %d: %w", i, err)})
	}
	return t
}

func (c *Core) logAttrs(args []any) []any {
	return append([]any{"node", string(c.id), "term", c.term, "role", c.role.String(),
		"commit", c.commit}, args...)
}

func (c *Core) logInfo(msg string, args ...any)  { c.logger.Info(msg, c.logAttrs(args)...) }
func (c *Core) logDebug(msg string, args ...any) { c.logger.Debug(msg, c.logAttrs(args)...) }
