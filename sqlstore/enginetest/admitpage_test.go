package enginetest

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sqlstore"
)

// admitWait bounds what must happen; a pass takes milliseconds.
const admitWait = 60 * time.Second

// TestABacklogHidesNoOne: a key's backlog longer than one admission page
// (WithFetchBatch) must not hide the runs behind it: a run of another key,
// enqueued last, starts while the backlog's one slot is taken. For every
// kind of admission policy that makes a run wait, and for runs parked
// between two attempts.
func TestABacklogHidesNoOne(t *testing.T) {
	label := func(name string) workflow.ConcurrencyKey {
		return workflow.KeyFunc(func(j workflow.Job) string { return j.Labels[name] })
	}
	noCap := func(context.Context, string) (int, error) { return workflow.NoCap, nil }
	// Two pages and a part: the shortest backlog that hides a run which only
	// the third page shows.
	const page, backlog = 5, 12
	for _, tc := range []struct {
		name   string
		policy func(*workflow.Workflow)
		// snooze: every run ran once and is parked between two attempts,
		// due again.
		snooze bool
	}{
		{"concurrency key", func(w *workflow.Workflow) { w.Concurrency = &workflow.Concurrency{Key: label("a"), MaxRuns: 1} }, false},
		{"fifo key", func(w *workflow.Workflow) {
			w.Concurrency = &workflow.Concurrency{Key: label("a"), MaxRuns: 1, FIFO: true}
		}, false},
		{"rate limit", func(w *workflow.Workflow) {
			w.RateLimits = []workflow.RateLimit{{Key: label("a"), Limit: 1, Per: time.Hour}}
		}, false},
		{"limits without a scope", func(w *workflow.Workflow) {
			w.ConcurrencyLimits = []workflow.ConcurrencyLimit{{Key: label("a"), MaxRuns: 1}, {Key: label("b"), MaxRuns: 1}}
		}, false},
		{"scoped limits held while running", func(w *workflow.Workflow) {
			w.ConcurrencyLimits = []workflow.ConcurrencyLimit{{Key: label("a"), MaxRuns: 1, Hold: workflow.HoldWhileRunning, Scope: "a"},
				{Key: label("b"), MaxRuns: 2, Hold: workflow.HoldWhileRunning, Scope: "b"},
				{Key: label("all"), MaxRuns: 9, MaxRunsOf: noCap, Hold: workflow.HoldWhileRunning, Scope: "all"}}
		}, false},
		{"scoped limits, the backlog parked", func(w *workflow.Workflow) {
			w.ConcurrencyLimits = []workflow.ConcurrencyLimit{{Key: label("a"), MaxRuns: 1, Hold: workflow.HoldWhileRunning, Scope: "a"},
				{Key: label("b"), MaxRuns: 2, Hold: workflow.HoldWhileRunning, Scope: "b"}}
		}, true},
	} {
		for _, e := range engines(t) {
			t.Run(tc.name+"/"+e.name, func(t *testing.T) {
				db, prefix := e.open(t)
				// The parked runs come due by this clock, all at once. On the
				// real one a snooze shorter than the backlog's round brings
				// the first runs back to the slot before the last ever had it.
				clk := clock.NewFake(start)
				c := newClient(t, e, db, prefix, sqlstore.WithFetchBatch(page), sqlstore.WithWorkers(4), sqlstore.WithClock(clk))
				var mu sync.Mutex
				started := map[string]int{}
				parking := tc.snooze
				release := make(chan struct{})
				wf := workflow.Workflow{Name: "page", Retry: *workflow.RetriesNone(), Steps: []workflow.Step{{Name: "a", Run: func(ctx context.Context, in []byte) ([]byte, error) {
					mu.Lock()
					started[string(in)]++
					park := parking
					mu.Unlock()
					if park {
						return nil, workflow.Snooze(time.Hour)
					}
					select {
					case <-release:
					case <-ctx.Done():
					}
					return in, ctx.Err()
				}}}}
				tc.policy(&wf)
				ctx := startWith(t, c, wf)
				enqueue := func(key, name string) {
					if _, err := c.Enqueue(ctx, workflow.Job{Workflow: wf.Name, Payload: []byte(name), Labels: map[string]string{"a": key, "b": key, "all": "x"}}); err != nil {
						t.Fatal(err)
					}
				}
				count := func() (n int) { mu.Lock(); defer mu.Unlock(); return len(started) }
				for i := range backlog {
					enqueue("busy", fmt.Sprintf("busy-%d", i))
				}
				if tc.snooze {
					// The free run is parked too, behind all of them.
					enqueue("free", "free")
					waitFor(t, admitWait, "every run parked", func() bool { return count() == backlog+1 })
					time.Sleep(50 * testPoll) // the last of them gives its slots back
					mu.Lock()
					parking, started = false, map[string]int{}
					mu.Unlock()
					clk.Advance(2 * time.Hour) // every one is due and wants a slot
				} else {
					waitFor(t, admitWait, "the first of the backlog", func() bool { return count() == 1 })
					enqueue("free", "free")
				}
				waitFor(t, admitWait, "the run of the free key behind the backlog", func() bool { mu.Lock(); defer mu.Unlock(); return started["free"] == 1 && len(started) >= 2 })
				time.Sleep(20 * testPoll)
				if n := count(); n != 2 {
					t.Fatalf("%d runs started, want the backlog's one and the free key's", n)
				}
				close(release)
			})
		}
	}
}

// TestABacklogKeepsItsOtherKeys: leaving a backlog's runs out of the later
// pages changes no one's turn. The last run of the backlog also needs the
// key z, so a run behind it that needs only z waits, though z is free
// (ConcurrencyLimit: a waiting run is not overtaken on any of its keys).
func TestABacklogKeepsItsOtherKeys(t *testing.T) {
	label := func(name string) workflow.ConcurrencyKey {
		return workflow.KeyFunc(func(j workflow.Job) string { return j.Labels[name] })
	}
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			db, prefix := e.open(t)
			c := newClient(t, e, db, prefix, sqlstore.WithFetchBatch(5), sqlstore.WithWorkers(4))
			var mu sync.Mutex
			var order []string
			release := make(chan struct{})
			wf := workflow.Workflow{Name: "turns", Steps: []workflow.Step{{Name: "a", Run: func(ctx context.Context, in []byte) ([]byte, error) {
				mu.Lock()
				order = append(order, string(in))
				mu.Unlock()
				select {
				case <-release:
				case <-ctx.Done():
				}
				return in, ctx.Err()
			}}}, ConcurrencyLimits: []workflow.ConcurrencyLimit{{Key: label("a"), MaxRuns: 1, Scope: "a"}, {Key: label("b"), MaxRuns: 1, Scope: "b"}}}
			ctx := startWith(t, c, wf)
			enqueue := func(name, a, b string) {
				if _, err := c.Enqueue(ctx, workflow.Job{Workflow: wf.Name, Payload: []byte(name), Labels: map[string]string{"a": a, "b": b}}); err != nil {
					t.Fatal(err)
				}
			}
			for i := range 11 {
				enqueue(fmt.Sprintf("busy-%d", i), "busy", "y")
			}
			enqueue("busy-z", "busy", "z")
			enqueue("only-z", "other", "z")
			enqueue("free", "third", "w")
			got := func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), order...) }
			waitFor(t, admitWait, "the free run", func() bool { return len(got()) == 2 })
			time.Sleep(30 * testPoll)
			if g := got(); len(g) != 2 || !slices.Contains(g, "busy-0") || !slices.Contains(g, "free") {
				t.Fatalf("started %v, want busy-0 and free: only-z waits behind busy-z", g)
			}
			close(release)
			waitFor(t, admitWait, "every run", func() bool { return len(got()) == 14 })
			at := map[string]int{}
			for i, n := range got() {
				at[n] = i
			}
			if at["only-z"] < at["busy-z"] {
				t.Fatalf("only-z overtook busy-z: %v", got())
			}
		})
	}
}
