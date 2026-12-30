package backendtest

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
)

// invWorld is one round: the engines, what the test started and what it
// saw.
type invWorld struct {
	t    *testing.T
	be   backend.Backend
	rnd  *rand.Rand
	engs []*engine.Engine
	defs []workflow.Definition
	flow workflow.Flow[invIn, string]
	sig  workflow.Signal[int]

	mu      sync.Mutex
	errs    []string
	caps    map[string][]invCap                // per key: the caps in force over time
	live    map[string]map[int]time.Time       // per key: started runs not seen final, by N
	entered map[int]bool                       // runs that have entered a call: they won their slots
	running map[string]map[workflow.RunID]int  // per key: runs inside a call now
	callCtx map[workflow.RunID]context.Context // the ctx of a run's call while it is inside one
	ids     map[int]workflow.RunID             // N to run
	waits   map[workflow.RunID]bool            // runs that wait for the signal
	done    map[workflow.RunID]int             // done notices per run
	outs    map[string]string                  // run and record key: the saved output
	workers []*invWorker
	stalls  int
	peak    int
}

type invCap struct {
	at time.Time
	l  backend.Limit
}

type invWorker struct {
	w    *engine.Worker
	done chan error
}

func (iw *invWorld) failf(format string, args ...any) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	iw.errs = append(iw.errs, fmt.Sprintf(format, args...))
}

// startWorker starts worker i on its engine.
func (iw *invWorld) startWorker(ctx context.Context, i int) *invWorker {
	w := iw.engs[i].Worker(engine.Slots(4))
	if err := w.Register(iw.defs...); err != nil {
		iw.t.Fatal(err)
	}
	iwk := &invWorker{w: w, done: make(chan error, 1)}
	go func() { iwk.done <- w.Start(ctx) }()
	return iwk
}

// stopWorker stops a random worker in the middle of its passes, as a
// shutdown does, and starts a fresh one in its place.
func (iw *invWorld) stopWorker(ctx context.Context) {
	iw.mu.Lock()
	i := iw.rnd.Intn(len(iw.workers))
	old := iw.workers[i]
	iw.mu.Unlock()
	dctx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	_ = old.w.Drain(dctx)
	cancel()
	select {
	case err := <-old.done:
		if err != nil && ctx.Err() == nil {
			iw.failf("worker %d stopped with %v", i, err)
		}
	case <-time.After(invEndLimit):
		iw.failf("worker %d did not stop after Drain", i)
		return
	}
	w := iw.startWorker(ctx, i)
	iw.mu.Lock()
	iw.workers[i] = w
	iw.mu.Unlock()
}

// sweep forgets the live entries of runs that reached a final status.
func (iw *invWorld) sweep(ctx context.Context) {
	iw.mu.Lock()
	type ent struct {
		key string
		n   int
		id  workflow.RunID
	}
	var ents []ent
	for k, m := range iw.live {
		for n := range m {
			if id, ok := iw.ids[n]; ok {
				ents = append(ents, ent{k, n, id})
			}
		}
	}
	iw.mu.Unlock()
	for _, e := range ents {
		row, err := iw.be.Get(ctx, workflow.RunRef{ID: e.id})
		if err == nil && row.Status.Ended() {
			iw.mu.Lock()
			delete(iw.live[e.key], e.n)
			delete(iw.ids, e.n)
			iw.mu.Unlock()
		}
	}
}

// finish lifts every limit, sends every waiting run its signal and waits
// until every run of the backend, children included, has ended.
func (iw *invWorld) finish(ctx context.Context) {
	for _, k := range invKeys {
		iw.mu.Lock()
		iw.caps[k] = append(iw.caps[k], invCap{at: time.Now(), l: backend.NoLimit})
		iw.mu.Unlock()
		if err := iw.engs[0].SetLimit(ctx, k, backend.NoLimit); err != nil {
			iw.failf("lift limit %s: %v", k, err)
		}
	}
	iw.mu.Lock()
	var waits []workflow.RunID
	for id := range iw.waits {
		waits = append(waits, id)
	}
	iw.mu.Unlock()
	for _, id := range waits {
		err := workflow.Send(ctx, iw.engs[0], workflow.RunRef{ID: id}, iw.sig, 2, workflow.DeliveryID("final"))
		if err != nil && !errors.Is(err, workflow.ErrRunEnded) {
			iw.failf("final signal %s: %v", id, err)
		}
	}
	var open []backend.RunRow
	// a look lists every run: looks close together would take the database from
	// the workers, and leases would run out
	if withinEvery(invEndLimit, 50*time.Millisecond, func() bool { open = iw.open(ctx); return len(open) == 0 }) {
		return
	}
	for _, r := range open[:min(len(open), 10)] {
		iw.failf("run lost: %s (%s) is %s, due %v, waits %v, needs %v", r.ID, r.Flow, r.Status, r.DueAt, r.Waits, r.NeedsKey)
	}
}

// open lists every run of the backend that has not ended. A failed or
// changed run counts as open: nothing in this test fails.
func (iw *invWorld) open(ctx context.Context) []backend.RunRow {
	var out []backend.RunRow
	q := backend.RunQuery{Limit: 500}
	for {
		page, err := iw.engs[0].Query(ctx, q)
		if err != nil {
			iw.failf("query: %v", err)
			return nil
		}
		for _, r := range page.Runs {
			if !r.Status.Ended() {
				out = append(out, r)
			}
		}
		if page.Next == "" {
			return out
		}
		q.After = page.Next
	}
}

func (iw *invWorld) liveCount() int {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	c := 0
	for _, m := range iw.live {
		c += len(m)
	}
	return c
}
