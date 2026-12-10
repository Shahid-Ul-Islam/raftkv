// Package tcp is a raft.Transport over TCP.
//
// Each node listens on one address. For every peer it keeps one outbound
// connection, used only for messages to that peer; replies come back on the
// peer's own outbound connection. A connection starts with an 8-byte magic
// header followed by a stream of gob-encoded raft.Messages.
//
// Delivery is best effort, which is all Raft needs. Send never blocks: each
// peer has a bounded queue, and messages are dropped if it is full or the
// peer cannot be reached. A broken connection is redialed with backoff.
//
// Peer addresses are plain configuration, so a fault-injecting proxy can be
// placed between nodes by pointing a node's peer addresses at the proxy.
//
// There is no authentication or encryption, and gob decoding is not
// hardened against hostile input: run it only on a trusted network.
package tcp

import (
	"bufio"
	"encoding/gob"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"raftkv/raft"
)

const magic = "RAFTKV01"

// Config configures a Transport.
type Config struct {
	ID         raft.NodeID
	ListenAddr string                 // e.g. "127.0.0.1:7001"
	Peers      map[raft.NodeID]string // peer addresses; an entry for ID is ignored

	QueueSize    int           // per-peer outbound queue (default 1024)
	DialTimeout  time.Duration // default 500ms
	WriteTimeout time.Duration // default 2s
	// MaxBackoff caps the redial backoff (default 100ms). Keep it below
	// the minimum election timeout: otherwise a restarted peer can go
	// longer than its election timeout without hearing from the leader,
	// start an election, and (without pre-vote) depose a healthy leader.
	MaxBackoff time.Duration
	Logger     *slog.Logger // default: discard
}

// Transport is a TCP raft.Transport.
type Transport struct {
	cfg  Config
	ln   net.Listener
	recv chan raft.Message
	log  *slog.Logger

	peers map[raft.NodeID]*peer

	mu      sync.Mutex
	inbound map[net.Conn]struct{}

	closing   chan struct{}
	closeOnce sync.Once
	readers   sync.WaitGroup // inbound connection readers + accept loop
	senders   sync.WaitGroup

	dropped atomic.Int64
}

// New starts listening on cfg.ListenAddr and returns the transport.
func New(cfg Config) (*Transport, error) {
	if cfg.QueueSize == 0 {
		cfg.QueueSize = 1024
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 500 * time.Millisecond
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = 2 * time.Second
	}
	if cfg.MaxBackoff == 0 {
		cfg.MaxBackoff = 100 * time.Millisecond
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	t := &Transport{
		cfg:     cfg,
		ln:      ln,
		recv:    make(chan raft.Message, 4096),
		log:     cfg.Logger.With("node", string(cfg.ID), "component", "transport"),
		peers:   map[raft.NodeID]*peer{},
		inbound: map[net.Conn]struct{}{},
		closing: make(chan struct{}),
	}
	for id, addr := range cfg.Peers {
		if id == cfg.ID {
			continue
		}
		p := &peer{t: t, id: id, addr: addr, queue: make(chan raft.Message, cfg.QueueSize)}
		t.peers[id] = p
		t.senders.Add(1)
		go p.run()
	}
	t.readers.Add(1)
	go t.acceptLoop()
	return t, nil
}

// Addr returns the address the transport listens on.
func (t *Transport) Addr() net.Addr { return t.ln.Addr() }

// Dropped returns how many outbound messages were dropped so far.
func (t *Transport) Dropped() int64 { return t.dropped.Load() }

// Send queues m for m.To. It never blocks.
func (t *Transport) Send(m raft.Message) {
	p := t.peers[m.To]
	if p == nil {
		t.dropped.Add(1)
		return
	}
	select {
	case p.queue <- m:
	default:
		t.dropped.Add(1)
	}
}

// Receive returns incoming messages. It is closed after Close.
func (t *Transport) Receive() <-chan raft.Message { return t.recv }

// Close stops the listener and all connections and waits for every
// goroutine to exit.
func (t *Transport) Close() error {
	t.closeOnce.Do(func() {
		close(t.closing)
		t.ln.Close()
		t.mu.Lock()
		for c := range t.inbound {
			c.Close()
		}
		t.mu.Unlock()
		t.senders.Wait()
		t.readers.Wait()
		close(t.recv)
	})
	return nil
}

// ---------------------------------------------------------------------------
// Inbound

func (t *Transport) acceptLoop() {
	defer t.readers.Done()
	for {
		c, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.closing:
				return
			default:
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			t.log.Warn("accept failed", "err", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		t.mu.Lock()
		select {
		case <-t.closing:
			t.mu.Unlock()
			c.Close()
			return
		default:
		}
		t.inbound[c] = struct{}{}
		t.readers.Add(1)
		t.mu.Unlock()
		go t.readLoop(c)
	}
}

func (t *Transport) readLoop(c net.Conn) {
	defer t.readers.Done()
	defer func() {
		c.Close()
		t.mu.Lock()
		delete(t.inbound, c)
		t.mu.Unlock()
	}()
	r := bufio.NewReader(c)
	hdr := make([]byte, len(magic))
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(r, hdr); err != nil || string(hdr) != magic {
		t.log.Warn("rejecting connection with bad header", "remote", c.RemoteAddr().String())
		return
	}
	c.SetReadDeadline(time.Time{})
	dec := gob.NewDecoder(r)
	for {
		var m raft.Message
		if err := dec.Decode(&m); err != nil {
			select {
			case <-t.closing:
			default:
				if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
					t.log.Debug("inbound connection ended", "remote", c.RemoteAddr().String(), "err", err)
				}
			}
			return
		}
		if m.To != t.cfg.ID {
			continue // misrouted
		}
		select {
		case t.recv <- m:
		case <-t.closing:
			return
		}
	}
}

// ---------------------------------------------------------------------------
// Outbound

type peer struct {
	t     *Transport
	id    raft.NodeID
	addr  string
	queue chan raft.Message

	conn net.Conn
	bw   *bufio.Writer
	enc  *gob.Encoder
}

func (p *peer) run() {
	defer p.t.senders.Done()
	defer p.disconnect()
	backoff := 10 * time.Millisecond
	for {
		var m raft.Message
		select {
		case m = <-p.queue:
		case <-p.t.closing:
			return
		}
		if p.conn == nil {
			if err := p.connect(); err != nil {
				// Peer unreachable. Queued messages are stale by the time
				// it is back; drop them rather than replay old traffic.
				n := 1 + p.drain()
				p.t.dropped.Add(int64(n))
				p.t.log.Debug("dial failed", "peer", string(p.id), "addr", p.addr, "err", err,
					"dropped", n, "backoff", backoff)
				select {
				case <-time.After(backoff):
				case <-p.t.closing:
					return
				}
				backoff = min(backoff*2, p.t.cfg.MaxBackoff)
				continue
			}
			backoff = 10 * time.Millisecond
		}
		if err := p.write(m); err != nil {
			p.t.dropped.Add(1)
			p.t.log.Debug("send failed, reconnecting", "peer", string(p.id), "err", err)
			p.disconnect()
		}
	}
}

// write encodes m and anything else already queued, then flushes once.
func (p *peer) write(m raft.Message) error {
	p.conn.SetWriteDeadline(time.Now().Add(p.t.cfg.WriteTimeout))
	for {
		if err := p.enc.Encode(&m); err != nil {
			return err
		}
		select {
		case m = <-p.queue:
			continue
		default:
		}
		return p.bw.Flush()
	}
}

func (p *peer) connect() error {
	d := net.Dialer{Timeout: p.t.cfg.DialTimeout}
	c, err := d.Dial("tcp", p.addr)
	if err != nil {
		return err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	p.conn = c
	p.bw = bufio.NewWriter(c)
	p.bw.WriteString(magic)
	p.enc = gob.NewEncoder(p.bw) // a new gob stream per connection
	return nil
}

func (p *peer) disconnect() {
	if p.conn != nil {
		p.conn.Close()
		p.conn, p.bw, p.enc = nil, nil, nil
	}
}

func (p *peer) drain() int {
	n := 0
	for {
		select {
		case <-p.queue:
			n++
		default:
			return n
		}
	}
}

var _ raft.Transport = (*Transport)(nil)
