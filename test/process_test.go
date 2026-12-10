package test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"raftkv/kv"
)

// binDir holds raftkv and raftkvd, built once by TestMain.
var binDir string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "raftkv-bin-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	gobin := filepath.Join(runtime.GOROOT(), "bin", "go")
	build := exec.Command(gobin, "build", "-o", dir+string(filepath.Separator), "raftkv/cmd/...")
	build.Stdout, build.Stderr = os.Stderr, os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "building binaries:", err)
		os.Exit(1)
	}
	binDir = dir
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// ---------------------------------------------------------------------------
// A cluster of real raftkvd processes.

type procCluster struct {
	t         *testing.T
	ids       []string
	raftAddrs []string
	httpAddrs map[string]string
	dirs      map[string]string
	logs      map[string]string

	mu    sync.Mutex
	procs map[string]*exec.Cmd
	// exited is closed when a process exits; unexpected exits fail the test.
	exited   map[string]chan struct{}
	expected map[string]bool // exits we caused
}

func startProcCluster(t *testing.T, n int) *procCluster {
	t.Helper()
	addrs := freePorts(t, 2*n)
	c := &procCluster{t: t, httpAddrs: map[string]string{}, dirs: map[string]string{},
		logs: map[string]string{}, procs: map[string]*exec.Cmd{},
		exited: map[string]chan struct{}{}, expected: map[string]bool{}}
	root := t.TempDir()
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n%d", i+1)
		c.ids = append(c.ids, id)
		c.raftAddrs = append(c.raftAddrs, id+"="+addrs[2*i])
		c.httpAddrs[id] = addrs[2*i+1]
		c.dirs[id] = filepath.Join(root, id)
		c.logs[id] = filepath.Join(root, id+".log")
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.kill(id)
		}
		if t.Failed() {
			for _, id := range c.ids {
				c.dumpLog(id, 30)
			}
		}
	})
	return c
}

func (c *procCluster) httpList() string {
	var hs []string
	for _, id := range c.ids {
		hs = append(hs, id+"="+c.httpAddrs[id])
	}
	return strings.Join(hs, ",")
}

func (c *procCluster) addrs() []string {
	var out []string
	for _, id := range c.ids {
		out = append(out, c.httpAddrs[id])
	}
	return out
}

func (c *procCluster) start(id string) {
	c.t.Helper()
	logf, err := os.OpenFile(c.logs[id], os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(binDir, "raftkvd"), "-id", id,
		"-raft-addrs", strings.Join(c.raftAddrs, ","), "-http-addrs", c.httpList(),
		"-data", c.dirs[id], "-status-interval", "1s")
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	done := make(chan struct{})
	c.mu.Lock()
	c.procs[id], c.exited[id], c.expected[id] = cmd, done, false
	c.mu.Unlock()
	go func() {
		err := cmd.Wait()
		logf.Close()
		c.mu.Lock()
		expected := c.expected[id]
		c.mu.Unlock()
		if !expected {
			c.t.Errorf("%s exited unexpectedly: %v", id, err)
		}
		close(done)
	}()
}

// kill sends SIGKILL to id and waits for it to die.
func (c *procCluster) kill(id string) {
	c.mu.Lock()
	cmd, done := c.procs[id], c.exited[id]
	if cmd != nil {
		c.expected[id] = true
		c.procs[id] = nil
	}
	c.mu.Unlock()
	if cmd == nil {
		return
	}
	cmd.Process.Signal(syscall.SIGKILL)
	<-done
}

func (c *procCluster) running(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.procs[id] != nil
}

func (c *procCluster) status(id string) (kv.Status, bool) {
	cl := &http.Client{Timeout: time.Second}
	resp, err := cl.Get("http://" + c.httpAddrs[id] + "/status")
	if err != nil {
		return kv.Status{}, false
	}
	defer resp.Body.Close()
	var s kv.Status
	return s, json.NewDecoder(resp.Body).Decode(&s) == nil
}

// leader waits for a leader that a majority of running nodes follow.
func (c *procCluster) leader() string {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		votes := map[string]int{}
		var leaderTerm = map[string]uint64{}
		for _, id := range c.ids {
			if s, ok := c.status(id); ok {
				if s.Role == "leader" {
					leaderTerm[id] = s.Term
				}
				if s.Leader != "" {
					votes[string(s.Leader)]++
				}
			}
		}
		for l := range leaderTerm {
			if votes[l] > len(c.ids)/2 {
				return l
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader within 15s")
	return ""
}

// waitConverged waits until every running node has applied the same index
// and holds the same number of keys, and returns that number.
func (c *procCluster) waitConverged() int {
	c.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		var applied []uint64
		var keys []int
		ok := true
		for _, id := range c.ids {
			if !c.running(id) {
				continue
			}
			s, up := c.status(id)
			if !up || s.Applied != s.Commit {
				ok = false
				break
			}
			applied = append(applied, s.Applied)
			keys = append(keys, s.Keys)
		}
		last = fmt.Sprint(applied, keys)
		if ok && len(applied) > 0 && allEqual(applied) && allEqual(keys) {
			return keys[0]
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("replicas did not converge: applied/keys %s", last)
	return 0
}

func allEqual[T comparable](xs []T) bool {
	for _, x := range xs[1:] {
		if x != xs[0] {
			return false
		}
	}
	return true
}

func (c *procCluster) dumpLog(id string, lines int) {
	b, _ := os.ReadFile(c.logs[id])
	ls := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(ls) > lines {
		ls = ls[len(ls)-lines:]
	}
	c.t.Logf("---- last %d lines of %s ----\n%s", len(ls), id, strings.Join(ls, "\n"))
}

func freePorts(t *testing.T, n int) []string {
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

// ---------------------------------------------------------------------------
// Writers: concurrent clients that record every acknowledged put.

type writers struct {
	stop chan struct{}
	wg   sync.WaitGroup
	mu   sync.Mutex
	acks map[string]string
	errs int
}

func startWriters(t *testing.T, addrs []string, n int) *writers {
	w := &writers{stop: make(chan struct{}), acks: map[string]string{}}
	for i := 0; i < n; i++ {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			cl := kv.NewClient(addrs)
			for j := 0; ; j++ {
				select {
				case <-w.stop:
					return
				default:
				}
				k, v := fmt.Sprintf("w%d-%06d", i, j), fmt.Sprintf("%x", rand.Uint64())
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				err := cl.Put(ctx, k, []byte(v))
				cancel()
				w.mu.Lock()
				if err == nil {
					w.acks[k] = v
				} else {
					w.errs++
				}
				w.mu.Unlock()
			}
		}()
	}
	return w
}

func (w *writers) finish() map[string]string {
	close(w.stop)
	w.wg.Wait()
	return w.acks
}

func (w *writers) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.acks)
}

// verifyAcked reads every acknowledged key back through the API.
func verifyAcked(t *testing.T, addrs []string, acks map[string]string) {
	t.Helper()
	type kvp struct{ k, v string }
	ch := make(chan kvp)
	var wg sync.WaitGroup
	var mu sync.Mutex
	bad := 0
	for r := 0; r < 16; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := kv.NewClient(addrs)
			for p := range ch {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				v, found, err := cl.Get(ctx, p.k)
				cancel()
				if err != nil || !found || string(v) != p.v {
					mu.Lock()
					if bad++; bad <= 10 {
						t.Errorf("acknowledged write %s=%s lost: got %q found=%v err=%v", p.k, p.v, v, found, err)
					}
					mu.Unlock()
				}
			}
		}()
	}
	for k, v := range acks {
		ch <- kvp{k, v}
	}
	close(ch)
	wg.Wait()
}

// ---------------------------------------------------------------------------
// Tests

func TestProcessKillLeaderUnderLoad(t *testing.T) {
	c := startProcCluster(t, 3)
	old := c.leader()
	w := startWriters(t, c.addrs(), 4)
	time.Sleep(2 * time.Second)
	termBefore, _ := c.status(old)
	c.kill(old)
	killedAt := w.count()
	newL := c.leader()
	if newL == old {
		t.Fatalf("killed leader %s still reported as leader", old)
	}
	time.Sleep(2 * time.Second)
	c.start(old) // restart from its data directory
	time.Sleep(2 * time.Second)
	acks := w.finish()
	keys := c.waitConverged()
	verifyAcked(t, c.addrs(), acks)
	if keys < len(acks) {
		t.Fatalf("replicas hold %d keys, fewer than %d acknowledged", keys, len(acks))
	}
	s, _ := c.status(newL)
	t.Logf("leader %s (term %d) SIGKILLed after %d acks; %s took over (term now %d); "+
		"%d acknowledged writes, all readable; %d keys on every replica; %d client errors",
		old, termBefore.Term, killedAt, newL, s.Term, len(acks), keys, w.errs)
	if len(acks) <= killedAt {
		t.Fatal("no writes succeeded after the leader was killed")
	}
}

func TestProcessKillAllNodesAtOnce(t *testing.T) {
	c := startProcCluster(t, 3)
	c.leader()
	w := startWriters(t, c.addrs(), 4)
	time.Sleep(2 * time.Second)
	// Crash every node at the same moment, mid-load: anything that was
	// acknowledged must have been fsynced on a majority.
	var wg sync.WaitGroup
	for _, id := range c.ids {
		wg.Add(1)
		go func() { defer wg.Done(); c.kill(id) }()
	}
	wg.Wait()
	before := w.count()
	time.Sleep(500 * time.Millisecond)
	for _, id := range c.ids {
		c.start(id)
	}
	c.leader()
	time.Sleep(time.Second)
	acks := w.finish()
	keys := c.waitConverged()
	verifyAcked(t, c.addrs(), acks)
	t.Logf("%d writes acknowledged before the crash, %d in total; all readable after restarting all nodes; %d keys per replica",
		before, len(acks), keys)
}

func TestProcessRepeatedCrashes(t *testing.T) {
	c := startProcCluster(t, 5)
	c.leader()
	w := startWriters(t, c.addrs(), 6)
	r := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1))
	kills, leaderKills := 0, 0
	end := time.Now().Add(10 * time.Second)
	for time.Now().Before(end) {
		// Kill the leader half the time, a random node otherwise. Never
		// more than two of five down, so a majority remains.
		var victim string
		if r.IntN(2) == 0 {
			if s, ok := c.status(c.ids[0]); ok && s.Leader != "" {
				victim = string(s.Leader)
				leaderKills++
			}
		}
		if victim == "" || !c.running(victim) {
			victim = c.ids[r.IntN(len(c.ids))]
		}
		c.kill(victim)
		kills++
		time.Sleep(time.Duration(200+r.IntN(500)) * time.Millisecond)
		c.start(victim)
		time.Sleep(time.Duration(200+r.IntN(500)) * time.Millisecond)
	}
	acks := w.finish()
	keys := c.waitConverged()
	verifyAcked(t, c.addrs(), acks)
	t.Logf("%d SIGKILLs (%d aimed at the leader) in 10s; %d acknowledged writes all readable; %d keys per replica; %d client errors",
		kills, leaderKills, len(acks), keys, w.errs)
}

// TestCLI drives the raftkv binary: cluster start (with kill/restart on
// stdin) and put/get/delete/status.
func TestCLI(t *testing.T) {
	// cluster start uses consecutive ports: raft on base..base+2, http on
	// base+3..base+5.
	base := consecutivePorts(t, 6)
	raftPort, httpPort := base, base+3
	data := t.TempDir()
	addrs := fmt.Sprintf("127.0.0.1:%d,127.0.0.1:%d,127.0.0.1:%d", httpPort, httpPort+1, httpPort+2)

	cmd := exec.Command(filepath.Join(binDir, "raftkv"), "cluster", "start", "-n", "3", "-data", data,
		"-raft-port", fmt.Sprint(raftPort), "-http-port", fmt.Sprint(httpPort))
	stdin, _ := cmd.StdinPipe()
	var out bytes.Buffer
	var outMu sync.Mutex
	cmd.Stdout = writerFunc(func(p []byte) (int, error) { outMu.Lock(); defer outMu.Unlock(); return out.Write(p) })
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// exited is closed (so it can be observed any number of times) once the
	// supervisor has exited; waitErr is its exit status.
	exited := make(chan struct{})
	var waitErr error
	go func() { waitErr = cmd.Wait(); close(exited) }()
	defer func() {
		select {
		case <-exited:
		default:
			cmd.Process.Signal(syscall.SIGTERM)
			<-exited
		}
	}()

	cli := func(args ...string) (string, error) {
		c := exec.Command(filepath.Join(binDir, "raftkv"), append([]string{"-addrs", addrs, "-timeout", "20s"}, args...)...)
		b, err := c.CombinedOutput()
		return string(b), err
	}
	mustCLI := func(want string, args ...string) {
		t.Helper()
		got, err := cli(args...)
		if err != nil || got != want {
			t.Fatalf("raftkv %v = %q, %v; want %q", args, got, err, want)
		}
	}
	mustCLI("", "put", "greeting", "hello world")
	mustCLI("hello world\n", "get", "greeting")
	st, err := cli("status")
	if err != nil {
		t.Fatalf("status: %v\n%s", err, st)
	}
	leader := ""
	for _, line := range strings.Split(st, "\n") {
		if f := strings.Fields(line); len(f) > 2 && f[2] == "leader" {
			leader = f[1]
		}
	}
	if leader == "" {
		t.Fatalf("no leader in status:\n%s", st)
	}
	fmt.Fprintf(stdin, "kill %s\n", leader)
	mustCLI("", "put", "after", "kill")
	mustCLI("kill\n", "get", "after")
	fmt.Fprintf(stdin, "restart %s\n", leader)
	mustCLI("", "delete", "greeting")
	if out, err := cli("get", "greeting"); err == nil || !strings.Contains(out, "not found") {
		t.Fatalf("get deleted key: %q, %v", out, err)
	}
	fmt.Fprintln(stdin, "quit")
	select {
	case <-exited:
		if waitErr != nil {
			t.Fatalf("cluster start exited with %v", waitErr)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("cluster start did not exit on quit")
	}
	outMu.Lock()
	o := out.String()
	outMu.Unlock()
	for _, want := range []string{leader + ": exited (signal: killed)", leader + ": restarted"} {
		if !strings.Contains(o, want) {
			t.Fatalf("supervisor output missing %q:\n%s", want, o)
		}
	}
	// Each node wrote a structured log with term, role and commit.
	b, _ := os.ReadFile(filepath.Join(data, "n1.log"))
	for _, want := range []string{"term=", "role=", "commit="} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("n1.log lacks %q", want)
		}
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// consecutivePorts finds n consecutive free loopback ports.
func consecutivePorts(t *testing.T, n int) int {
	t.Helper()
	for attempt := 0; attempt < 50; attempt++ {
		base := 20000 + rand.IntN(30000)
		var ls []net.Listener
		ok := true
		for i := 0; i < n; i++ {
			l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+i))
			if err != nil {
				ok = false
				break
			}
			ls = append(ls, l)
		}
		for _, l := range ls {
			l.Close()
		}
		if ok {
			return base
		}
	}
	t.Fatal("no consecutive free ports")
	return 0
}
