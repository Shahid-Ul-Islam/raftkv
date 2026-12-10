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
type progress struct {
	next  uint64
	match uint64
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

// CommittedEntries returns the committed entries that have not been
// returned before, in log order, and marks them applied. The caller must
// apply them to its state machine in this order.
func (c *Core) CommittedEntries() ([]Entry, error) {
	if c.broken != nil {
		return nil, c.broken
	}
	if c.applied >= c.commit {
		return nil, nil
	}
	ents, err := c.storage.Entries(c.applied+1, c.commit+1)
	if err != nil {
		c.fail(err)
		return nil, c.broken
	}
	c.applied = c.commit
	return ents, nil
}

// Tick advances logical time by one tick.
func (c *Core) Tick() (err error) {
	defer c.guard(&err)
	if c.role == Leader {
		c.heartbeatElapsed++
		if c.heartbeatElapsed >= c.cfg.HeartbeatTick {
			c.heartbeatElapsed = 0
			c.broadcastAppend()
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
		c.progress[p] = &progress{next: last + 1}
	}
	c.logInfo("became leader")
	c.broadcastAppend()
}

// ---------------------------------------------------------------------------
// Log replication (§5.3) -- heartbeats only for now.

func (c *Core) broadcastAppend() {
	for _, p := range c.peers {
		if p != c.id {
			c.sendAppend(p)
		}
	}
}

func (c *Core) sendAppend(to NodeID) {
	pr := c.progress[to]
	prev := pr.next - 1
	c.send(Message{
		Type:         MsgAppend,
		To:           to,
		PrevLogIndex: prev,
		PrevLogTerm:  c.termAt(prev),
		LeaderCommit: c.commit,
	})
}

func (c *Core) handleAppend(m Message) {
	if c.role == Leader {
		// Two leaders in one term would violate Election Safety.
		panic(fmt.Sprintf("raft: %s is leader in term %d and got %v", c.id, c.term, m))
	}
	if c.role == Candidate || c.leader != m.From {
		c.becomeFollower(m.Term, m.From)
	}
	c.resetElectionTimer()
	c.send(Message{Type: MsgAppendResp, To: m.From, Success: true, PrevLogIndex: m.PrevLogIndex})
}

func (c *Core) handleAppendResp(m Message) {}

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
