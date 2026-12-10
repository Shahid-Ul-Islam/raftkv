package kv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"raftkv/raft"
)

// HTTP headers used by the API.
const (
	HeaderClientID = "Raftkv-Client"
	HeaderSeq      = "Raftkv-Seq"
	HeaderLeader   = "Raftkv-Leader" // on redirects and 503s: leader's node ID, if known
)

// MaxValueBytes caps the size of a value in a PUT.
const MaxValueBytes = 1 << 20

// ServerConfig configures a Server.
type ServerConfig struct {
	ID        raft.NodeID
	Node      *raft.Node
	HTTPAddrs map[raft.NodeID]string // host:port of every node's HTTP API, for redirects
	// RequestTimeout bounds how long a request waits for its entry to be
	// applied (default 3s). On timeout the outcome is unknown; the client
	// should retry with the same sequence number.
	RequestTimeout time.Duration
	Logger         *slog.Logger
}

// Server applies committed entries to a Store and serves the HTTP API.
//
// Every request, reads included, goes through the Raft log, so reads are
// linearizable without leases or ReadIndex.
type Server struct {
	cfg   ServerConfig
	node  *raft.Node
	log   *slog.Logger
	store *Store
	done  chan struct{}

	mu      sync.Mutex
	waiters map[uint64]*waiter  // by Command.Nonce
	byIndex map[uint64][]uint64 // log index -> nonces proposed there
	applied uint64
	keys    int
}

type waiter struct {
	ch   chan outcome // buffered, receives exactly one outcome
	done bool
}

type outcome struct {
	res  Result
	lost bool // a different entry was committed at our index
}

// Errors from Do.
var (
	// ErrLost means the proposal was overwritten after a leadership
	// change. It was not executed; retry with the same sequence number.
	ErrLost = errors.New("kv: proposal lost to a leadership change, retry")
	// ErrTimeout means the outcome is unknown; retry with the same sequence
	// number (deduplication makes that safe).
	ErrTimeout = errors.New("kv: timed out waiting for commit, retry")
)

// NewServer starts applying committed entries from cfg.Node.
func NewServer(cfg ServerConfig) *Server {
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 3 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Server{
		cfg:     cfg,
		node:    cfg.Node,
		log:     cfg.Logger.With("node", string(cfg.ID), "component", "kv"),
		store:   NewStore(),
		done:    make(chan struct{}),
		waiters: map[uint64]*waiter{},
		byIndex: map[uint64][]uint64{},
	}
	go s.applyLoop()
	return s
}

// Done is closed when the apply loop exits (after the node stops).
func (s *Server) Done() <-chan struct{} { return s.done }

func (s *Server) applyLoop() {
	defer close(s.done)
	for e := range s.node.Committed() {
		cmd, res, ok := s.store.Apply(e)
		s.mu.Lock()
		s.applied = e.Index
		s.keys = s.store.Len()
		if ok {
			if w := s.waiters[cmd.Nonce]; w != nil && !w.done {
				w.done = true
				w.ch <- outcome{res: res}
			}
		}
		// Anyone else who proposed at this index lost their entry.
		for _, nonce := range s.byIndex[e.Index] {
			if w := s.waiters[nonce]; w != nil && !w.done {
				w.done = true
				w.ch <- outcome{lost: true}
			}
		}
		delete(s.byIndex, e.Index)
		s.mu.Unlock()
	}
}

// Do proposes cmd and waits for its result. It returns raft.ErrNotLeader
// if this node is not the leader, ErrLost or ErrTimeout if the client
// should retry, or a context error.
func (s *Server) Do(ctx context.Context, cmd Command) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()

	cmd.Nonce = rand.Uint64()
	w := &waiter{ch: make(chan outcome, 1)}
	s.mu.Lock()
	s.waiters[cmd.Nonce] = w
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.waiters, cmd.Nonce)
		s.mu.Unlock()
	}()

	idx, _, err := s.node.Propose(ctx, EncodeCommand(cmd))
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return Result{}, ErrTimeout
		}
		return Result{}, err
	}
	s.mu.Lock()
	if !w.done {
		if s.applied >= idx {
			// Index already applied, and it was not ours (we would have
			// been notified by nonce): our entry was overwritten.
			w.done = true
			w.ch <- outcome{lost: true}
		} else {
			s.byIndex[idx] = append(s.byIndex[idx], cmd.Nonce)
		}
	}
	s.mu.Unlock()

	select {
	case o := <-w.ch:
		if o.lost {
			return Result{}, ErrLost
		}
		return o.res, nil
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return Result{}, ErrTimeout
		}
		return Result{}, ctx.Err()
	}
}

// Status is reported by GET /status.
type Status struct {
	ID               raft.NodeID `json:"id"`
	Term             uint64      `json:"term"`
	Role             string      `json:"role"`
	Leader           raft.NodeID `json:"leader"`
	LeaderHTTP       string      `json:"leader_http,omitempty"`
	Commit           uint64      `json:"commit"`
	Applied          uint64      `json:"applied"`
	LastIndex        uint64      `json:"last_index"`
	Keys             int         `json:"keys"`
	ApplyBacklog     uint64      `json:"apply_backlog"`
	ApplyBacklogPeak uint64      `json:"apply_backlog_peak"`
}

// Status returns the node and state machine status.
func (s *Server) Status() Status {
	st := s.node.Status()
	cur, peak := s.node.ApplyBacklog()
	s.mu.Lock()
	applied, keys := s.applied, s.keys
	s.mu.Unlock()
	return Status{
		ID: st.ID, Term: st.Term, Role: st.Role.String(), Leader: st.Leader,
		LeaderHTTP: s.cfg.HTTPAddrs[st.Leader], Commit: st.Commit, Applied: applied,
		LastIndex: st.LastIndex, Keys: keys, ApplyBacklog: cur, ApplyBacklogPeak: peak,
	}
}

// ---------------------------------------------------------------------------
// HTTP API
//
//	GET    /kv/{key}   200 + value | 404
//	PUT    /kv/{key}   body = value; 204
//	DELETE /kv/{key}   204 (whether or not the key existed)
//	GET    /status     JSON Status
//
// PUT and DELETE need the Raftkv-Client and Raftkv-Seq headers; GET may
// send them. A node that is not the leader answers 307 with Location
// pointing at the leader, or 503 if it does not know one. 503 also means
// "retry": the proposal was lost or timed out. 409 means the sequence number
// is older than the client's latest.

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) { s.serveKV(w, r, OpGet) })
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) { s.serveKV(w, r, OpPut) })
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) { s.serveKV(w, r, OpDelete) })
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s.Status())
	})
	return mux
}

func (s *Server) serveKV(w http.ResponseWriter, r *http.Request, op Op) {
	cmd := Command{Op: op, Key: r.PathValue("key"), ClientID: r.Header.Get(HeaderClientID)}
	if cmd.Key == "" {
		http.Error(w, "empty key", http.StatusBadRequest)
		return
	}
	if v := r.Header.Get(HeaderSeq); v != "" {
		seq, err := strconv.ParseUint(v, 10, 64)
		if err != nil || seq == 0 {
			http.Error(w, "bad "+HeaderSeq, http.StatusBadRequest)
			return
		}
		cmd.Seq = seq
	}
	if (cmd.ClientID == "") != (cmd.Seq == 0) {
		http.Error(w, HeaderClientID+" and "+HeaderSeq+" go together", http.StatusBadRequest)
		return
	}
	if op != OpGet && cmd.ClientID == "" {
		http.Error(w, "writes need "+HeaderClientID+" and "+HeaderSeq, http.StatusBadRequest)
		return
	}
	if op == OpPut {
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxValueBytes))
		if err != nil {
			http.Error(w, "value too large or unreadable", http.StatusRequestEntityTooLarge)
			return
		}
		cmd.Value = b
	}

	res, err := s.Do(r.Context(), cmd)
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		s.redirect(w, r)
		return
	case errors.Is(err, ErrLost), errors.Is(err, ErrTimeout), errors.Is(err, raft.ErrStopped):
		w.Header().Set("Retry-After", "1")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	case err != nil:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	switch res.Err {
	case "":
	case ErrStale:
		http.Error(w, "sequence number is older than this client's latest request", http.StatusConflict)
		return
	default:
		http.Error(w, res.Err, http.StatusBadRequest)
		return
	}
	if op != OpGet {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if !res.Found {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(res.Value)
}

func (s *Server) redirect(w http.ResponseWriter, r *http.Request) {
	leader := s.node.Status().Leader
	addr := s.cfg.HTTPAddrs[leader]
	if leader == raft.None || leader == s.cfg.ID || addr == "" {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "no leader known", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set(HeaderLeader, string(leader))
	// 307 keeps the method and body (a 302 may be turned into a GET).
	http.Redirect(w, r, fmt.Sprintf("http://%s%s", addr, r.URL.RequestURI()), http.StatusTemporaryRedirect)
}
