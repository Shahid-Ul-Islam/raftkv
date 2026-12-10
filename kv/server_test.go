package kv_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"raftkv/internal/testcluster"
	"raftkv/kv"
	"raftkv/raft"
	"raftkv/transport/memnet"
)

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

var noRedirect = &http.Client{
	Timeout:       10 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func rawRequest(t *testing.T, method, addr, key, body, client string, seq uint64) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(method, "http://"+addr+"/kv/"+key, strings.NewReader(body))
	if client != "" {
		req.Header.Set(kv.HeaderClientID, client)
		req.Header.Set(kv.HeaderSeq, fmt.Sprint(seq))
	}
	resp, err := noRedirect.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestPutGetDelete(t *testing.T) {
	c := testcluster.Start(t, testcluster.Options{})
	c.WaitLeader()
	cl := c.Client()
	if _, found, err := cl.Get(ctx(t), "missing"); err != nil || found {
		t.Fatalf("get missing: found=%v err=%v", found, err)
	}
	keys := []string{"plain", "with space", "slash/inside", "pct%41", "ünïcode"}
	for _, k := range keys {
		if err := cl.Put(ctx(t), k, []byte("v-"+k)); err != nil {
			t.Fatalf("put %q: %v", k, err)
		}
	}
	for _, k := range keys {
		v, found, err := cl.Get(ctx(t), k)
		if err != nil || !found || string(v) != "v-"+k {
			t.Fatalf("get %q = %q, %v, %v", k, v, found, err)
		}
	}
	if err := cl.Delete(ctx(t), "plain"); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := cl.Get(ctx(t), "plain"); found {
		t.Fatal("deleted key still present")
	}
	// Binary values survive.
	bin := []byte{0, 1, 2, 0xff, 0xfe}
	cl.Put(ctx(t), "bin", bin)
	if v, _, _ := cl.Get(ctx(t), "bin"); string(v) != string(bin) {
		t.Fatalf("binary value mangled: %v", v)
	}
	// Every replica applied the same state.
	c.WaitApplied(10 * time.Second)
	for _, id := range c.IDs {
		if got := c.Member(id).Server.Status().Keys; got != len(keys) { // -plain +bin
			t.Fatalf("%s has %d keys, want %d", id, got, len(keys))
		}
	}
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	c := testcluster.Start(t, testcluster.Options{})
	l := c.WaitLeader()
	var f raft.NodeID
	for _, id := range c.IDs {
		if id != l {
			f = id
			break
		}
	}
	// Wait for the follower to know the leader.
	for c.Member(f).Node.Status().Leader != l {
		time.Sleep(5 * time.Millisecond)
	}
	resp := rawRequest(t, "PUT", c.HTTPAddrs[f], "k", "v", "cli", 1)
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if loc := resp.Header.Get("Location"); loc != "http://"+c.HTTPAddrs[l]+"/kv/k" {
		t.Fatalf("Location = %q", loc)
	}
	if resp.Header.Get(kv.HeaderLeader) != string(l) {
		t.Fatalf("leader header %q", resp.Header.Get(kv.HeaderLeader))
	}
	// /status on the follower names the leader.
	sresp, err := http.Get("http://" + c.HTTPAddrs[f] + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer sresp.Body.Close()
	var st kv.Status
	json.NewDecoder(sresp.Body).Decode(&st)
	if st.Role != "follower" || st.Leader != l || st.LeaderHTTP != c.HTTPAddrs[l] {
		t.Fatalf("status %+v", st)
	}
}

func TestBadRequests(t *testing.T) {
	c := testcluster.Start(t, testcluster.Options{})
	l := c.WaitLeader()
	addr := c.HTTPAddrs[l]
	if r := rawRequest(t, "PUT", addr, "k", "v", "", 0); r.StatusCode != http.StatusBadRequest {
		t.Fatalf("put without client id: %d", r.StatusCode)
	}
	req, _ := http.NewRequest("PUT", "http://"+addr+"/kv/k", strings.NewReader("v"))
	req.Header.Set(kv.HeaderClientID, "c")
	req.Header.Set(kv.HeaderSeq, "zero")
	resp, _ := noRedirect.Do(req)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad seq: %d", resp.StatusCode)
	}
	big := strings.Repeat("x", kv.MaxValueBytes+1)
	if r := rawRequest(t, "PUT", addr, "k", big, "c", 1); r.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("huge value: %d", r.StatusCode)
	}
}

func TestRetriedRequestAppliedOnce(t *testing.T) {
	c := testcluster.Start(t, testcluster.Options{})
	l := c.WaitLeader()
	addr := c.HTTPAddrs[l]
	expect := func(r *http.Response, code int) {
		t.Helper()
		if r.StatusCode != code {
			b, _ := io.ReadAll(r.Body)
			t.Fatalf("status %d (%s), want %d", r.StatusCode, b, code)
		}
	}
	expect(rawRequest(t, "PUT", addr, "k", "from-a", "a", 1), 204)
	expect(rawRequest(t, "PUT", addr, "k", "from-b", "b", 1), 204)
	// a retries seq 1, as if the first reply had been lost.
	expect(rawRequest(t, "PUT", addr, "k", "from-a", "a", 1), 204)
	r := rawRequest(t, "GET", addr, "k", "", "", 0)
	expect(r, 200)
	if b, _ := io.ReadAll(r.Body); string(b) != "from-b" {
		t.Fatalf("k = %q: retry was applied twice", b)
	}
	// a moves on to seq 2, then a delayed copy of seq 1 arrives.
	expect(rawRequest(t, "DELETE", addr, "k", "", "a", 2), 204)
	expect(rawRequest(t, "PUT", addr, "k", "from-a", "a", 1), 409)
	expect(rawRequest(t, "GET", addr, "k", "", "", 0), 404)
}

func TestNoQuorumGives503(t *testing.T) {
	c := testcluster.Start(t, testcluster.Options{RequestTimeout: 500 * time.Millisecond})
	c.WaitLeader()
	c.Kill(c.IDs[0])
	c.Kill(c.IDs[1])
	survivor := c.IDs[2]
	// Whether the survivor is a stale leader (proposal times out) or a
	// candidate (no leader known), the answer is 503.
	time.Sleep(500 * time.Millisecond)
	r := rawRequest(t, "PUT", c.HTTPAddrs[survivor], "k", "v", "c", 1)
	if r.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d", r.StatusCode)
	}
	// Once a peer returns, the same client request succeeds.
	c.Restart(c.IDs[0])
	cl := c.Client()
	if err := cl.Put(ctx(t), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
}

// TestLostProposalIsReported: an isolated leader accepts a proposal that
// can never commit; the new majority commits other entries at that index.
// After healing, the old leader must report the proposal as lost (so the
// client retries), well before the request timeout.
func TestLostProposalIsReported(t *testing.T) {
	net := memnet.New(1)
	c := testcluster.Start(t, testcluster.Options{MemNet: net, RequestTimeout: 15 * time.Second})
	old := c.WaitLeader()
	net.Isolate(old)

	type res struct {
		err error
		d   time.Duration
	}
	done := make(chan res, 1)
	start := time.Now()
	go func() {
		_, err := c.Member(old).Server.Do(context.Background(),
			kv.Command{Op: kv.OpPut, Key: "lost", Value: []byte("x"), ClientID: "z", Seq: 1})
		done <- res{err, time.Since(start)}
	}()

	// The majority elects a new leader and commits several entries.
	var nl raft.NodeID
	for deadline := time.Now().Add(10 * time.Second); ; {
		if l, ok := c.Leader(); ok && l != old {
			nl = l
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no new leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cl := kv.NewClient([]string{c.HTTPAddrs[nl]})
	for i := 0; i < 5; i++ {
		if err := cl.Put(ctx(t), fmt.Sprintf("k%d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	net.Heal()
	select {
	case r := <-done:
		if !errors.Is(r.err, kv.ErrLost) {
			t.Fatalf("err = %v, want ErrLost", r.err)
		}
		t.Logf("lost proposal reported after %v", r.d.Round(time.Millisecond))
	case <-time.After(12 * time.Second):
		t.Fatal("lost proposal not reported")
	}
	if _, found, _ := c.Client().Get(ctx(t), "lost"); found {
		t.Fatal("lost write is visible")
	}
}

func TestClientsSurviveLeaderKill(t *testing.T) {
	c := testcluster.Start(t, testcluster.Options{})
	c.WaitLeader()
	var mu sync.Mutex
	acked := map[string]string{}
	stop := make(chan struct{})
	wctx := ctx(t)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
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
				k, v := fmt.Sprintf("w%d-%d", w, i), fmt.Sprintf("val%d", i)
				if err := cl.Put(wctx, k, []byte(v)); err != nil {
					t.Errorf("put %s: %v", k, err)
					return
				}
				mu.Lock()
				acked[k] = v
				mu.Unlock()
			}
		}()
	}
	time.Sleep(500 * time.Millisecond)
	l := c.WaitLeader()
	c.Kill(l)
	time.Sleep(time.Second)
	c.Restart(l)
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()

	cl := c.Client()
	for k, v := range acked {
		got, found, err := cl.Get(ctx(t), k)
		if err != nil || !found || string(got) != v {
			t.Fatalf("acknowledged write %s=%s: got %q found=%v err=%v", k, v, got, found, err)
		}
	}
	t.Logf("%d acknowledged writes all readable after killing leader %s", len(acked), l)
}
