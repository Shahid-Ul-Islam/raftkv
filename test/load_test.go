// Package test holds integration tests that run whole clusters.
package test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"raftkv/internal/testcluster"
	"raftkv/raft"
)

func envDuration(t *testing.T, name string, def time.Duration) time.Duration {
	if v := os.Getenv(name); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatalf("bad %s: %v", name, err)
		}
		return d
	}
	return def
}

func envInt(t *testing.T, name string, def int) int {
	if v := os.Getenv(name); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("bad %s: %v", name, err)
		}
		return n
	}
	return def
}

// TestSustainedLoad runs concurrent clients doing puts against a 3-node TCP
// cluster, kills the leader halfway through and restarts it later, then
// checks that every acknowledged write is readable.
//
//	RAFTKV_LOAD_DURATION=60s  (default 5s)
//	RAFTKV_LOAD_CLIENTS=8     (default 8)
func TestSustainedLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("load test skipped in -short mode")
	}
	dur := envDuration(t, "RAFTKV_LOAD_DURATION", 5*time.Second)
	nClients := envInt(t, "RAFTKV_LOAD_CLIENTS", 8)
	c := testcluster.Start(t, testcluster.Options{N: 3})
	c.WaitLeader()

	type ack struct {
		key, val string
		at       time.Duration
		lat      time.Duration
	}
	var (
		mu       sync.Mutex
		acks     []ack
		failures atomic.Int64
	)
	start := time.Now()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < nClients; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := c.Client()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := fmt.Sprintf("c%d-%06d", w, i)
				v := fmt.Sprintf("%d-%x", i, rand.Uint64())
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				t0 := time.Now()
				err := cl.Put(ctx, k, []byte(v))
				cancel()
				if err != nil {
					// Outcome unknown; not counted as acknowledged.
					failures.Add(1)
					t.Logf("client %d: put %s failed: %v", w, k, err)
					continue
				}
				mu.Lock()
				acks = append(acks, ack{k, v, time.Since(start), time.Since(t0)})
				mu.Unlock()
			}
		}()
	}

	// Sample apply backlogs. A killed node's own peak counter is captured
	// before it is killed.
	var (
		sampleMu   sync.Mutex
		peakSample = map[raft.NodeID]uint64{}
		peakNode   = map[raft.NodeID]uint64{} // max over incarnations of Node's own peak
	)
	notePeaks := func() {
		sampleMu.Lock()
		defer sampleMu.Unlock()
		for _, id := range c.IDs {
			if m := c.Member(id); m != nil {
				cur, peak := m.Node.ApplyBacklog()
				peakSample[id] = max(peakSample[id], cur)
				peakNode[id] = max(peakNode[id], peak)
			}
		}
	}
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		tk := time.NewTicker(50 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
				notePeaks()
			}
		}
	}()

	// Kill the leader halfway; restart it a while later.
	time.Sleep(dur / 2)
	killed := c.WaitLeader()
	notePeaks()
	killAt := time.Since(start)
	c.Kill(killed)
	restartAfter := max(dur/6, 2*time.Second)
	time.Sleep(restartAfter)
	restartAt := time.Since(start)
	c.Restart(killed)
	if rest := dur - time.Since(start); rest > 0 {
		time.Sleep(rest)
	}
	close(stop)
	wg.Wait()
	<-samplerDone
	elapsed := time.Since(start)

	// Let the restarted node catch up and replay, watching its backlog.
	catchStart := time.Now()
	for done := false; !done; {
		notePeaks()
		done = true
		l := c.WaitLeader()
		target := c.Member(l).Node.Status().Commit
		for _, id := range c.IDs {
			if c.Member(id).Server.Status().Applied < target {
				done = false
			}
		}
		if time.Since(catchStart) > 60*time.Second {
			t.Fatal("restarted node did not catch up within 60s")
		}
		time.Sleep(10 * time.Millisecond)
	}
	notePeaks()
	catchUp := time.Since(catchStart)

	// Every acknowledged write must be readable through the API.
	readStart := time.Now()
	var readErrs atomic.Int64
	ch := make(chan ack)
	var rg sync.WaitGroup
	for r := 0; r < 16; r++ {
		rg.Add(1)
		go func() {
			defer rg.Done()
			cl := c.Client()
			for a := range ch {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				v, found, err := cl.Get(ctx, a.key)
				cancel()
				if err != nil || !found || string(v) != a.val {
					if readErrs.Add(1) <= 10 {
						t.Errorf("acknowledged write %s=%s: got %q found=%v err=%v", a.key, a.val, v, found, err)
					}
				}
			}
		}()
	}
	for _, a := range acks {
		ch <- a
	}
	close(ch)
	rg.Wait()
	readTime := time.Since(readStart)

	// Replicas agree on the number of keys (>= acknowledged: a write whose
	// reply timed out may still have been applied).
	keys := map[raft.NodeID]int{}
	for _, id := range c.IDs {
		keys[id] = c.Member(id).Server.Status().Keys
	}
	for _, id := range c.IDs {
		if keys[id] != keys[c.IDs[0]] || keys[id] < len(acks) {
			t.Errorf("key counts differ or too low: %v (acked %d)", keys, len(acks))
			break
		}
	}

	for id, p := range peakNode {
		if p > 256 {
			t.Errorf("%s: apply backlog peaked at %d, above the 256 cap", id, p)
		}
	}

	// Report.
	lats := make([]time.Duration, len(acks))
	perSec := make([]int, int(elapsed/time.Second)+1)
	ats := make([]time.Duration, len(acks))
	for i, a := range acks {
		lats[i] = a.lat
		perSec[int(a.at/time.Second)]++
		ats[i] = a.at
	}
	slices.Sort(lats)
	slices.Sort(ats)
	var gap, gapAt time.Duration
	for i := 1; i < len(ats); i++ {
		if d := ats[i] - ats[i-1]; d > gap {
			gap, gapAt = d, ats[i-1]
		}
	}
	pct := func(p float64) time.Duration {
		if len(lats) == 0 {
			return 0
		}
		return lats[min(len(lats)-1, int(float64(len(lats))*p))]
	}
	t.Logf("duration %v, %d clients, leader %s killed at %v, restarted at %v",
		elapsed.Round(time.Millisecond), nClients, killed, killAt.Round(time.Millisecond), restartAt.Round(time.Millisecond))
	t.Logf("acknowledged puts: %d (%.0f/s overall); failed (outcome unknown): %d",
		len(acks), float64(len(acks))/elapsed.Seconds(), failures.Load())
	t.Logf("puts per second: %v", perSec)
	t.Logf("latency p50 %v, p99 %v, max %v", pct(0.5).Round(time.Microsecond),
		pct(0.99).Round(time.Microsecond), pct(1).Round(time.Microsecond))
	t.Logf("longest gap without an ack: %v starting at %v", gap.Round(time.Millisecond), gapAt.Round(time.Millisecond))
	t.Logf("apply backlog peak (sampled every 50ms): %v", peakSample)
	t.Logf("apply backlog peak (node's own counter): %v", peakNode)
	t.Logf("restarted node caught up %v after load stopped; read back %d keys in %v, %d errors; keys per node %v",
		catchUp.Round(time.Millisecond), len(acks), readTime.Round(time.Millisecond),
		readErrs.Load(), keys)
}
