package raft

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// NodeConfig configures a Node.
type NodeConfig struct {
	Config
	Transport Transport
	// TickInterval is the wall-clock length of one tick (default 10ms).
	// With the defaults below, the election timeout is 150-300ms and the
	// heartbeat interval 30ms, the values suggested in §9.
	TickInterval time.Duration
	// MaxProposalBatch caps how many queued proposals are appended (and
	// fsynced) together (default 256).
	MaxProposalBatch int
	// MaxApplyBacklog caps how many committed entries may wait between Raft
	// and the consumer of Committed (default 256). Entries are read from
	// the log in chunks as the consumer catches up, so replaying a long log
	// after a restart does not load it all into memory at once.
	MaxApplyBacklog int
}

// ErrStopped is returned by a Node that has stopped.
var ErrStopped = errors.New("raft: node stopped")

// Node runs a Core in its own goroutine, driving it with a ticker, a
// Transport and client proposals. Committed entries are delivered, in order,
// on the channel returned by Committed.
//
// All access to the Core happens on the Node's goroutine.
type Node struct {
	core *Core
	tr   Transport
	cfg  NodeConfig

	propc chan proposal
	stopc chan struct{}
	done  chan struct{}
	once  sync.Once

	status atomic.Pointer[Status]
	err    error // set before done is closed

	applyMu   sync.Mutex
	applyCond *sync.Cond
	applyQ    []Entry
	applyDone bool
	committed chan Entry    // unbuffered: a send completes when the consumer has the entry
	applyWake chan struct{} // applier -> run loop: backlog has room again

	// Apply backlog: entries taken from the Core but not yet received by
	// the consumer of Committed. Never exceeds MaxApplyBacklog.
	enqueued, delivered atomic.Uint64
	backlogPeak         atomic.Uint64
}

// ApplyBacklog reports how many committed entries are waiting to be
// delivered on Committed, and the highest value seen since start.
func (n *Node) ApplyBacklog() (current, peak uint64) {
	d := n.delivered.Load() // load delivered first: enqueued >= delivered always
	return n.enqueued.Load() - d, n.backlogPeak.Load()
}

type proposal struct {
	data  []byte
	reply chan proposeResult
}

type proposeResult struct {
	index, term uint64
	err         error
}

// StartNode creates a Core from cfg and starts running it.
func StartNode(cfg NodeConfig) (*Node, error) {
	if cfg.Transport == nil {
		return nil, errors.New("raft: NodeConfig has no Transport")
	}
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 10 * time.Millisecond
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = 15
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = 3
	}
	if cfg.MaxProposalBatch == 0 {
		cfg.MaxProposalBatch = 256
	}
	if cfg.MaxApplyBacklog == 0 {
		cfg.MaxApplyBacklog = 256
	}
	core, err := NewCore(cfg.Config)
	if err != nil {
		return nil, err
	}
	n := &Node{
		core:      core,
		tr:        cfg.Transport,
		cfg:       cfg,
		propc:     make(chan proposal, cfg.MaxProposalBatch),
		stopc:     make(chan struct{}),
		done:      make(chan struct{}),
		committed: make(chan Entry),
		applyWake: make(chan struct{}, 1),
	}
	n.applyCond = sync.NewCond(&n.applyMu)
	n.publishStatus()
	go n.run()
	go n.deliverCommitted()
	return n, nil
}

// Status returns the most recent status of the node. It never blocks.
func (n *Node) Status() Status { return *n.status.Load() }

// Committed returns the channel of committed entries, in log order, starting
// from index 1 on every start (there are no snapshots yet, so the state
// machine is rebuilt by replay). The channel is closed after the node stops.
//
// The consumer must keep reading. A slow consumer does not block Raft:
// at most MaxApplyBacklog entries wait in between, and the rest stay in the
// log until there is room.
func (n *Node) Committed() <-chan Entry { return n.committed }

// Propose submits data to the log if this node is the leader. On success it
// returns the entry's index and term once the entry is durable in the
// leader's log; the entry is committed when it appears on Committed with
// the same index and term. Errors: ErrNotLeader, ErrStopped, ctx errors.
func (n *Node) Propose(ctx context.Context, data []byte) (index, term uint64, err error) {
	p := proposal{data: data, reply: make(chan proposeResult, 1)}
	select {
	case n.propc <- p:
	case <-n.done:
		return 0, 0, ErrStopped
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	}
	select {
	case r := <-p.reply:
		return r.index, r.term, r.err
	case <-n.done:
		return 0, 0, ErrStopped
	case <-ctx.Done():
		// The entry may still be appended; the caller cannot know.
		return 0, 0, ctx.Err()
	}
}

// Stop stops the node and waits for its goroutine to exit. It does not
// close the Transport.
func (n *Node) Stop() {
	n.once.Do(func() { close(n.stopc) })
	<-n.done
}

// Done is closed when the node has stopped, by Stop or by a fatal error.
func (n *Node) Done() <-chan struct{} { return n.done }

// Err returns the fatal error that stopped the node, if any. Valid after
// Done is closed.
func (n *Node) Err() error {
	<-n.done
	return n.err
}

func (n *Node) run() {
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer func() {
		ticker.Stop()
		n.applyMu.Lock()
		n.applyDone = true
		n.applyCond.Signal()
		n.applyMu.Unlock()
		close(n.done)
	}()
	recv := n.tr.Receive()
	for {
		var err error
		select {
		case <-n.stopc:
			return
		case <-ticker.C:
			err = n.core.Tick()
		case m, ok := <-recv:
			if !ok {
				n.err = errors.New("raft: transport closed")
				return
			}
			err = n.core.Step(m)
		case p := <-n.propc:
			err = n.propose(p)
		case <-n.applyWake:
			// The consumer made room; flush below fetches more entries.
		}
		if err == nil {
			err = n.flush()
		}
		if err != nil {
			n.err = err
			n.core.logger.Error("node stopping on fatal error", "node", string(n.core.id), "err", err)
			return
		}
	}
}

// propose appends p and any other queued proposals as one batch, so they
// share one fsync.
func (n *Node) propose(first proposal) error {
	batch := []proposal{first}
	for len(batch) < n.cfg.MaxProposalBatch {
		select {
		case p := <-n.propc:
			batch = append(batch, p)
			continue
		default:
		}
		break
	}
	data := make([][]byte, len(batch))
	for i, p := range batch {
		data[i] = p.data
	}
	index, term, err := n.core.Propose(data...)
	if err != nil && !errors.Is(err, ErrNotLeader) {
		for _, p := range batch {
			p.reply <- proposeResult{err: ErrStopped}
		}
		return err
	}
	for i, p := range batch {
		if err != nil {
			p.reply <- proposeResult{err: err}
		} else {
			p.reply <- proposeResult{index: index + uint64(i), term: term}
		}
	}
	return nil
}

// flush sends queued messages and hands committed entries to the applier.
// Core has already made everything durable that the messages depend on.
func (n *Node) flush() error {
	for _, m := range n.core.Messages() {
		n.tr.Send(m)
	}
	// Hand over committed entries, but never more than MaxApplyBacklog
	// outstanding. Anything beyond stays in the log; the applier wakes us
	// via applyWake when it has drained half the backlog.
	d := n.delivered.Load()
	room := int64(n.cfg.MaxApplyBacklog) - int64(n.enqueued.Load()-d)
	if room > 0 {
		ents, err := n.core.CommittedEntries(int(room))
		if err != nil {
			return err
		}
		if len(ents) > 0 {
			// Count before the applier can see them, so that
			// enqueued >= delivered holds at every instant.
			d := n.delivered.Load()
			backlog := n.enqueued.Add(uint64(len(ents))) - d
			if backlog > n.backlogPeak.Load() {
				n.backlogPeak.Store(backlog) // only this goroutine writes it
			}
			n.applyMu.Lock()
			n.applyQ = append(n.applyQ, ents...)
			n.applyCond.Signal()
			n.applyMu.Unlock()
		}
	}
	n.publishStatus()
	return nil
}

func (n *Node) publishStatus() {
	st := n.core.Status()
	n.status.Store(&st)
}

// deliverCommitted moves entries from the backlog to the committed channel,
// so a slow consumer never blocks the Raft goroutine.
func (n *Node) deliverCommitted() {
	defer close(n.committed)
	for {
		n.applyMu.Lock()
		for len(n.applyQ) == 0 && !n.applyDone {
			n.applyCond.Wait()
		}
		if len(n.applyQ) == 0 {
			n.applyMu.Unlock()
			return
		}
		q := n.applyQ
		n.applyQ = nil
		n.applyMu.Unlock()
		for _, e := range q {
			select {
			case n.committed <- e:
				backlog := n.enqueued.Load() - n.delivered.Add(1)
				if backlog <= uint64(n.cfg.MaxApplyBacklog/2) {
					select {
					case n.applyWake <- struct{}{}:
					default:
					}
				}
			case <-n.done:
				return
			}
		}
	}
}
