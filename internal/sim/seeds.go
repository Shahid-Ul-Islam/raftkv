package sim

import (
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
)

// DefaultSeeds is how many seeds Seeds runs when RAFT_SIM_SEEDS is unset.
const DefaultSeeds = 200

// Seeds runs fn once per seed as parallel subtests and logs a pass count.
//
//	RAFT_SIM_SEEDS=N   run seeds 1..N (default DefaultSeeds)
//	RAFT_SIM_SEED=S    run only seed S (to reproduce a failure)
func Seeds(t *testing.T, fn func(t *testing.T, seed uint64)) {
	t.Helper()
	var seeds []uint64
	if s := os.Getenv("RAFT_SIM_SEED"); s != "" {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatalf("bad RAFT_SIM_SEED %q", s)
		}
		seeds = []uint64{v}
	} else {
		n := uint64(DefaultSeeds)
		if s := os.Getenv("RAFT_SIM_SEEDS"); s != "" {
			v, err := strconv.ParseUint(s, 10, 64)
			if err != nil || v == 0 {
				t.Fatalf("bad RAFT_SIM_SEEDS %q", s)
			}
			n = v
		}
		for i := uint64(1); i <= n; i++ {
			seeds = append(seeds, i)
		}
	}
	if testing.Short() && len(seeds) > 20 {
		seeds = seeds[:20]
	}
	var passed, failed atomic.Int64
	t.Cleanup(func() {
		// Runs after all parallel subtests have finished.
		t.Logf("%s: %d/%d seeds passed", t.Name(), passed.Load(), passed.Load()+failed.Load())
	})
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			defer func() {
				if t.Failed() {
					failed.Add(1)
				} else {
					passed.Add(1)
				}
			}()
			fn(t, seed)
		})
	}
}
