package kv

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

// Client talks to a raftkv cluster over HTTP.
//
// It keeps one request outstanding at a time (calls are serialised), which
// is what the server's deduplication assumes. A request is retried, with
// the same sequence number, across redirects, lost proposals, timeouts and
// unreachable nodes until it succeeds or ctx ends. If ctx ends first the
// outcome of a write is unknown.
type Client struct {
	ID string

	mu     sync.Mutex
	addrs  []string // host:port of every node
	leader string   // last known leader address
	next   int      // round-robin position when no leader is known
	seq    uint64
	http   *http.Client
}

// ErrStaleSeq is returned if the cluster has seen a newer request from this
// client ID (e.g. two Clients share an ID).
var ErrStaleSeq = errors.New("kv: stale sequence number")

// NewClient returns a client for the nodes at addrs (host:port of their
// HTTP APIs), with a random client ID.
func NewClient(addrs []string) *Client {
	var b [8]byte
	rand.Read(b[:])
	return &Client{
		ID:    hex.EncodeToString(b[:]),
		addrs: append([]string(nil), addrs...),
		http: &http.Client{
			Timeout: 10 * time.Second,
			// Redirects are followed by hand to remember the leader.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, _, err := c.do(ctx, http.MethodPut, key, value, true)
	return err
}

// Delete removes key.
func (c *Client) Delete(ctx context.Context, key string) error {
	_, _, err := c.do(ctx, http.MethodDelete, key, nil, true)
	return err
}

// Get reads key. Reads go through the Raft log and are linearizable.
func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	return c.do(ctx, http.MethodGet, key, nil, false)
}

func (c *Client) do(ctx context.Context, method, key string, body []byte, write bool) ([]byte, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var seq uint64
	if write {
		c.seq++
		seq = c.seq
	}
	backoff := 10 * time.Millisecond
	var lastErr error
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return nil, false, fmt.Errorf("%w (last error: %v)", err, lastErr)
			}
			return nil, false, err
		}
		addr := c.target()
		val, found, retry, redirect, err := c.once(ctx, method, addr, key, body, seq)
		switch {
		case err == nil && !retry:
			c.leader = addr
			return val, found, nil
		case err != nil && !retry:
			return nil, false, err
		}
		lastErr = err
		if redirect != "" {
			c.leader = redirect
			if attempt < 3 {
				continue // follow immediately
			}
		} else {
			c.leader = "" // try the next node
			c.next++
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
		}
		backoff = min(backoff*2, 500*time.Millisecond)
	}
}

func (c *Client) target() string {
	if c.leader != "" {
		return c.leader
	}
	return c.addrs[c.next%len(c.addrs)]
}

// once performs one HTTP request. retry reports whether the request should
// be retried; redirect is the leader address from a 307.
func (c *Client) once(ctx context.Context, method, addr, key string, body []byte, seq uint64) (
	val []byte, found, retry bool, redirect string, err error) {

	u := "http://" + addr + "/kv/" + url.PathEscape(key)
	req, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(body))
	if err != nil {
		return nil, false, false, "", err
	}
	if seq != 0 {
		req.Header.Set(HeaderClientID, c.ID)
		req.Header.Set(HeaderSeq, strconv.FormatUint(seq, 10))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, false, true, "", err // unreachable: retry elsewhere
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, MaxValueBytes+1))
	if err != nil {
		return nil, false, true, "", err
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return b, true, false, "", nil
	case http.StatusNoContent:
		return nil, true, false, "", nil
	case http.StatusNotFound:
		return nil, false, false, "", nil
	case http.StatusTemporaryRedirect:
		loc, err := url.Parse(resp.Header.Get("Location"))
		if err != nil || loc.Host == "" {
			return nil, false, true, "", fmt.Errorf("bad redirect %q", resp.Header.Get("Location"))
		}
		return nil, false, true, loc.Host, fmt.Errorf("redirected to %s", loc.Host)
	case http.StatusServiceUnavailable:
		return nil, false, true, "", fmt.Errorf("%s: %s", addr, bytes.TrimSpace(b))
	case http.StatusConflict:
		return nil, false, false, "", ErrStaleSeq
	default:
		return nil, false, false, "", fmt.Errorf("%s: %s: %s", addr, resp.Status, bytes.TrimSpace(b))
	}
}
