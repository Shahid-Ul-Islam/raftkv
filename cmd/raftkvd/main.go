// Command raftkvd runs one raftkv node.
//
//	raftkvd -id n1 \
//	  -raft-addrs n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003 \
//	  -http-addrs n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003 \
//	  -data ./raftkv-data/n1
//
// The cluster membership is the set of IDs in -raft-addrs.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"raftkv/kv"
	"raftkv/raft"
	"raftkv/storage"
	"raftkv/transport/tcp"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "raftkvd:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		id             = flag.String("id", "", "this node's ID (required)")
		raftAddrs      = flag.String("raft-addrs", "", "id=host:port,... Raft addresses of all nodes (required)")
		httpAddrs      = flag.String("http-addrs", "", "id=host:port,... HTTP addresses of all nodes (required)")
		dataDir        = flag.String("data", "", "data directory (required)")
		tick           = flag.Duration("tick", 10*time.Millisecond, "Raft tick interval")
		logFormat      = flag.String("log-format", "text", "text or json")
		logLevel       = flag.String("log-level", "info", "debug, info, warn or error")
		statusInterval = flag.Duration("status-interval", 5*time.Second, "how often to log a status line (0 = never)")
	)
	flag.Parse()
	if *id == "" || *raftAddrs == "" || *httpAddrs == "" || *dataDir == "" {
		flag.Usage()
		return errors.New("-id, -raft-addrs, -http-addrs and -data are required")
	}
	rAddrs, err := parseAddrs(*raftAddrs)
	if err != nil {
		return fmt.Errorf("-raft-addrs: %w", err)
	}
	hAddrs, err := parseAddrs(*httpAddrs)
	if err != nil {
		return fmt.Errorf("-http-addrs: %w", err)
	}
	self := raft.NodeID(*id)
	if rAddrs[self] == "" || hAddrs[self] == "" {
		return fmt.Errorf("node %q missing from -raft-addrs or -http-addrs", self)
	}
	var peers []raft.NodeID
	for p := range rAddrs {
		if hAddrs[p] == "" {
			return fmt.Errorf("node %q has a raft address but no http address", p)
		}
		peers = append(peers, p)
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i] < peers[j] })

	logger, err := newLogger(*logFormat, *logLevel)
	if err != nil {
		return err
	}
	// The raft, transport and kv packages add the node ID themselves; the
	// daemon's own lines get it via nodeLog.
	nodeLog := logger.With("node", string(self))

	st, err := storage.Open(*dataDir)
	if err != nil {
		return err
	}
	defer st.Close()
	if n := st.TruncatedBytes(); n > 0 {
		nodeLog.Warn("cut torn tail from log during recovery", "bytes", n)
	}
	tr, err := tcp.New(tcp.Config{ID: self, ListenAddr: rAddrs[self], Peers: rAddrs, Logger: logger})
	if err != nil {
		return err
	}
	defer tr.Close()
	node, err := raft.StartNode(raft.NodeConfig{
		Config:       raft.Config{ID: self, Peers: peers, Storage: st, Logger: logger},
		Transport:    tr,
		TickInterval: *tick,
	})
	if err != nil {
		return err
	}
	defer node.Stop()
	srv := kv.NewServer(kv.ServerConfig{ID: self, Node: node, HTTPAddrs: hAddrs, Logger: logger})

	ln, err := net.Listen("tcp", hAddrs[self])
	if err != nil {
		return err
	}
	hs := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}
	httpErr := make(chan error, 1)
	go func() { httpErr <- hs.Serve(ln) }()
	nodeLog.Info("raftkvd started", "raft_addr", rAddrs[self], "http_addr", hAddrs[self],
		"data", *dataDir, "peers", fmt.Sprint(peers))

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	var statusC <-chan time.Time
	if *statusInterval > 0 {
		tk := time.NewTicker(*statusInterval)
		defer tk.Stop()
		statusC = tk.C
	}
	for {
		select {
		case <-statusC:
			s := srv.Status()
			nodeLog.Info("status", "term", s.Term, "role", s.Role, "leader", string(s.Leader),
				"commit", s.Commit, "applied", s.Applied, "last_index", s.LastIndex,
				"keys", s.Keys, "apply_backlog", s.ApplyBacklog)
		case sig := <-sigs:
			nodeLog.Info("shutting down", "signal", sig.String())
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			hs.Shutdown(ctx)
			cancel()
			return nil
		case err := <-httpErr:
			return fmt.Errorf("http server: %w", err)
		case <-node.Done():
			return fmt.Errorf("raft node stopped: %w", node.Err())
		}
	}
}

// parseAddrs parses "id=addr,id=addr".
func parseAddrs(s string) (map[raft.NodeID]string, error) {
	out := map[raft.NodeID]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("bad entry %q, want id=host:port", part)
		}
		if _, dup := out[raft.NodeID(id)]; dup {
			return nil, fmt.Errorf("duplicate id %q", id)
		}
		out[raft.NodeID(id)] = addr
	}
	if len(out) == 0 {
		return nil, errors.New("no addresses")
	}
	return out, nil
}

func newLogger(format, level string) (*slog.Logger, error) {
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("-log-level: %w", err)
	}
	opts := &slog.HandlerOptions{Level: lv}
	switch format {
	case "text":
		return slog.New(slog.NewTextHandler(os.Stderr, opts)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(os.Stderr, opts)), nil
	}
	return nil, fmt.Errorf("-log-format must be text or json, not %q", format)
}
