package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// clusterStart runs a local cluster of raftkvd processes in the foreground.
// Each node logs to <data>/<id>.log. While it runs, it reads commands from
// stdin:
//
//	status          show each node's process state
//	kill <id>       SIGKILL a node (simulates a crash)
//	stop <id>       SIGTERM a node (clean shutdown)
//	restart <id>    start a stopped or killed node again
//	quit            stop all nodes and exit (Ctrl-C does the same)
//
// If stdin is closed (EOF) the cluster keeps running until SIGINT/SIGTERM.
func clusterStart(args []string) error {
	fs := flag.NewFlagSet("cluster start", flag.ExitOnError)
	n := fs.Int("n", 3, "number of nodes (3 or 5 recommended)")
	data := fs.String("data", "./raftkv-data", "parent data directory; node i uses <data>/n<i>")
	raftPort := fs.Int("raft-port", 7001, "Raft port of node 1; node i uses raft-port+i-1")
	httpPort := fs.Int("http-port", 8001, "HTTP port of node 1; node i uses http-port+i-1")
	host := fs.String("host", "127.0.0.1", "address to bind")
	bin := fs.String("raftkvd", "", "path to the raftkvd binary (default: next to raftkv, then $PATH)")
	extra := fs.String("node-args", "", "extra arguments passed to every raftkvd, space-separated")
	fs.Parse(args)
	if *n < 1 {
		return errors.New("-n must be at least 1")
	}
	path, err := findRaftkvd(*bin)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(*data, 0o755); err != nil {
		return err
	}

	var ids, raftList, httpList, httpAddrs []string
	for i := 1; i <= *n; i++ {
		id := fmt.Sprintf("n%d", i)
		ids = append(ids, id)
		raftList = append(raftList, fmt.Sprintf("%s=%s:%d", id, *host, *raftPort+i-1))
		h := fmt.Sprintf("%s:%d", *host, *httpPort+i-1)
		httpList = append(httpList, fmt.Sprintf("%s=%s", id, h))
		httpAddrs = append(httpAddrs, h)
	}
	sup := &supervisor{procs: map[string]*proc{}}
	for _, id := range ids {
		a := []string{"-id", id, "-raft-addrs", strings.Join(raftList, ","),
			"-http-addrs", strings.Join(httpList, ","), "-data", filepath.Join(*data, id)}
		if *extra != "" {
			a = append(a, strings.Fields(*extra)...)
		}
		sup.procs[id] = &proc{id: id, bin: path, args: a, logPath: filepath.Join(*data, id+".log")}
	}
	for _, id := range ids {
		if err := sup.start(id); err != nil {
			sup.stopAll()
			return err
		}
	}
	fmt.Printf("raftkv cluster: %d nodes, data in %s\n", *n, *data)
	for i, id := range ids {
		p := sup.procs[id]
		fmt.Printf("  %s  pid %-6d raft %s  http %s  log %s\n", id, p.pid(),
			strings.SplitN(raftList[i], "=", 2)[1], httpAddrs[i], p.logPath)
	}
	fmt.Printf("client:  RAFTKV_ADDRS=%s raftkv put k v\n", strings.Join(httpAddrs, ","))
	fmt.Println("commands: status | kill <id> | stop <id> | restart <id> | quit")

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	lines := make(chan string)
	go func() {
		sc := bufio.NewScanner(os.Stdin)
		for sc.Scan() {
			lines <- sc.Text()
		}
		close(lines)
	}()
	for {
		select {
		case <-sigs:
			fmt.Println("stopping cluster")
			sup.stopAll()
			return nil
		case line, ok := <-lines:
			if !ok {
				lines = nil // EOF: keep running until a signal
				continue
			}
			f := strings.Fields(line)
			if len(f) == 0 {
				continue
			}
			switch {
			case f[0] == "quit" || f[0] == "exit":
				sup.stopAll()
				return nil
			case f[0] == "status":
				sup.printStatus()
			case len(f) == 2 && (f[0] == "kill" || f[0] == "stop" || f[0] == "restart"):
				if err := sup.command(f[0], f[1]); err != nil {
					fmt.Println("error:", err)
				}
			default:
				fmt.Println("commands: status | kill <id> | stop <id> | restart <id> | quit")
			}
		}
	}
}

func findRaftkvd(flagPath string) (string, error) {
	if flagPath != "" {
		return flagPath, nil
	}
	if self, err := os.Executable(); err == nil {
		p := filepath.Join(filepath.Dir(self), "raftkvd")
		if _, err := os.Stat(p); err == nil {
			return p, nil
		}
	}
	if p, err := exec.LookPath("raftkvd"); err == nil {
		return p, nil
	}
	return "", errors.New("raftkvd binary not found next to raftkv or in $PATH; build it with `go build -o bin/ ./cmd/...` or pass -raftkvd")
}

type supervisor struct {
	mu    sync.Mutex
	procs map[string]*proc
}

type proc struct {
	id, bin, logPath string
	args             []string

	cmd    *exec.Cmd
	exited chan struct{}
	state  string // running, exited (...)
}

func (p *proc) pid() int {
	if p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

func (s *supervisor) start(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.procs[id]
	if p == nil {
		return fmt.Errorf("no node %q", id)
	}
	if p.state == "running" {
		return fmt.Errorf("%s is already running", id)
	}
	logf, err := os.OpenFile(p.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(p.bin, p.args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		logf.Close()
		return fmt.Errorf("start %s: %w", id, err)
	}
	p.cmd, p.state, p.exited = cmd, "running", make(chan struct{})
	go func() {
		err := cmd.Wait()
		logf.Close()
		s.mu.Lock()
		if err != nil {
			p.state = "exited (" + err.Error() + ")"
		} else {
			p.state = "exited (0)"
		}
		s.mu.Unlock()
		fmt.Printf("%s: %s\n", id, p.state)
		close(p.exited)
	}()
	return nil
}

func (s *supervisor) command(verb, id string) error {
	if verb == "restart" {
		if err := s.start(id); err != nil {
			return err
		}
		fmt.Printf("%s: restarted, pid %d\n", id, s.procs[id].pid())
		return nil
	}
	s.mu.Lock()
	p := s.procs[id]
	s.mu.Unlock()
	if p == nil {
		return fmt.Errorf("no node %q", id)
	}
	sig := syscall.SIGKILL
	if verb == "stop" {
		sig = syscall.SIGTERM
	}
	s.mu.Lock()
	running := p.state == "running"
	s.mu.Unlock()
	if !running {
		return fmt.Errorf("%s is not running", id)
	}
	p.cmd.Process.Signal(sig)
	<-p.exited
	return nil
}

func (s *supervisor) printStatus() {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.procs))
	for id := range s.procs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		p := s.procs[id]
		fmt.Printf("  %s  pid %-6d %s\n", id, p.pid(), p.state)
	}
	fmt.Println("  (raftkv status shows terms, roles and commit indexes)")
}

// stopAll sends SIGTERM to every running node and waits up to 5s, then
// SIGKILLs any stragglers.
func (s *supervisor) stopAll() {
	s.mu.Lock()
	var running []*proc
	for _, p := range s.procs {
		if p.state == "running" {
			running = append(running, p)
			p.cmd.Process.Signal(syscall.SIGTERM)
		}
	}
	s.mu.Unlock()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for i, p := range running {
		select {
		case <-p.exited:
		case <-timeout.C:
			for _, q := range running[i:] {
				q.cmd.Process.Kill()
			}
			for _, q := range running[i:] {
				<-q.exited
			}
			return
		}
	}
}
