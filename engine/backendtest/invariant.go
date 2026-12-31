package backendtest

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
)

// The randomised invariant test (design 12, C14; 13, "Randomised
// invariants"): several workers, each on its own engine over one backend,
// while random starts, cancels, signals, limit changes, stalled passes and
// stopped workers interleave. It checks that a limit key never has more
// running runs than the highest cap in force since its oldest live run
// started, that no run is lost (at the end every run reaches a final status
// once limits are lifted and signals sent), that no run ends done twice, and
// that no saved call result is ever replaced by another.
//
// WF_INVARIANT_FOR sets how long it runs (default 3s); it runs rounds of at
// most invRound each on a fresh backend. A round's pace comes from its workers:
// what they ask of the backend are the events that calls, stalls and operations
// wait for, a random number of each time, and never for a length of time. WF_INVARIANT_SEED fixes the first
// round's seed; each round prints its seed when it fails. It is not part
// of Suite: a backend's test calls Invariants on its own.

const (
	invRound    = 20 * time.Second
	invWorkers  = 3
	invMaxLive  = 80
	invLease    = 300 * time.Millisecond
	invEndLimit = 90 * time.Second
)

var invKeys = []string{"k0", "k1", "k2"}

// invIn is an invariant run's input.
type invIn struct {
	N     int
	Key   string
	Wait  bool
	Child bool
}

// Invariants runs the randomised invariant test on backends h makes. It
// needs limits, queries and prune. The clock New is handed is the real one here.
func Invariants(t *testing.T, h Harness) {
	total := 3 * time.Second
	if v := os.Getenv("WF_INVARIANT_FOR"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatalf("WF_INVARIANT_FOR: %v", err)
		}
		total = d
	}
	seed := time.Now().UnixNano()
	if v := os.Getenv("WF_INVARIANT_SEED"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatalf("WF_INVARIANT_SEED: %v", err)
		}
		seed = n
	}
	invariants(t, h, seed, total, invRound)
}

// invariants runs rounds of at most round each for total. A round is a test of
// its own, so what h opened for it is closed before the next one: an hour of
// rounds on Postgres, each with its pool still open, ran out of connections in
// the seventh.
func invariants(t *testing.T, h Harness, seed int64, total, round time.Duration) {
	end := time.Now().Add(total)
	rounds, runs := 0, 0
	for i := int64(0); time.Now().Before(end) || rounds == 0; i++ {
		d := max(min(round, time.Until(end)), min(round, time.Second))
		var errs []string
		skipped := false
		t.Run(fmt.Sprintf("seed %d", seed+i), func(t *testing.T) {
			defer func() { skipped = t.Skipped() }()
			var n int
			n, errs = invRoundRun(t, h, seed+i, d)
			runs += n
			for _, e := range errs {
				t.Error(e)
			}
		})
		if skipped {
			t.SkipNow() // the round said why
		}
		if rounds++; t.Failed() {
			t.Fatalf("randomised invariants: round %d failed with seed %d (WF_INVARIANT_SEED=%d), %d errors", rounds, seed+i, seed+i, len(errs))
		}
	}
	t.Logf("randomised invariants: %d rounds, %d runs, first seed %d", rounds, runs, seed)
}

// invRoundRun runs one round and returns how many runs it started and the
// invariants it saw broken.
func invRoundRun(t *testing.T, h Harness, seed int64, d time.Duration) (int, []string) {
	be := hear(h.New(t, clock.Real{}))
	iw := &invWorld{t: t, be: be, rnd: rand.New(rand.NewSource(seed)), sig: workflow.NewSignal[int]("go"),
		caps: map[string][]invCap{}, live: map[string]map[int]time.Time{}, running: map[string]map[workflow.RunID]int{},
		callCtx: map[workflow.RunID]context.Context{},
		entered: map[int]bool{}, ids: map[int]workflow.RunID{}, waits: map[workflow.RunID]bool{},
		done: map[workflow.RunID]int{}, outs: map[string]string{}}
	for _, c := range []backend.Capability{backend.CapLimits, backend.CapQuery} {
		if !backend.Has(iw.be, c) {
			t.Skipf("the backend lacks %s", c)
		}
	}
	for _, k := range invKeys {
		iw.caps[k] = []invCap{{l: backend.MaxRuns(2)}}
		iw.live[k] = map[int]time.Time{}
		iw.running[k] = map[workflow.RunID]int{}
	}
	iw.defs = iw.flows()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	iw.round = ctx
	for i := 0; i < invWorkers; i++ {
		iw.engs = append(iw.engs, engine.New(iw.be, engine.Poll(10*time.Millisecond), engine.Lease(invLease),
			engine.Logger(nil), engine.Node("n"+strconv.Itoa(i)), engine.Observe(iw.observe)))
		iw.workers = append(iw.workers, iw.startWorker(ctx, i))
	}
	n := iw.chaos(ctx, d)
	iw.finish(ctx)
	cancel()
	for _, w := range iw.workers {
		<-w.done
	}
	iw.mu.Lock()
	defer iw.mu.Unlock()
	t.Logf("round seed %d: %d starts, %d done, %d stalled calls, peak %d runs of one key inside a call", seed, n, len(iw.done), iw.stalls, iw.peak)
	return n, iw.errs
}

// flows are the round's flows: a child that runs one call, and a flow
// limited by its input's key that runs calls, sleeps, may wait for a signal
// and may call the child.
func (iw *invWorld) flows() []workflow.Definition {
	child := workflow.Define("inv-child", func(ctx workflow.Ctx, in invIn) (string, error) {
		return workflow.Run(ctx, "work", iw.call(ctx, "", -1))
	})
	parent := workflow.Define("inv", func(ctx workflow.Ctx, in invIn) (string, error) {
		a, err := workflow.Run(ctx, "a", iw.call(ctx, in.Key, in.N))
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "nap", 5*time.Millisecond); err != nil {
			return "", err
		}
		if in.Wait {
			if _, err := workflow.Wait(ctx, "go", iw.sig); err != nil {
				return "", err
			}
		}
		if in.Child {
			if _, err := workflow.Call(ctx, "child", child, in); err != nil {
				return "", err
			}
		}
		b, err := workflow.Run(ctx, "b", iw.call(ctx, in.Key, in.N))
		return a + b, err
	}, workflow.Accepts(iw.sig)).LimitBy(2, func(in invIn) string { return in.Key })
	iw.flow = parent
	return []workflow.Definition{parent, child}
}

// invSeq makes every call's output unique, so a replaced output shows.
var invSeq struct {
	sync.Mutex
	n int
}
