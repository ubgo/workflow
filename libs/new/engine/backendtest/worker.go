package backendtest

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var workerCases = []testCase{
	{"worker/stops-claiming-and-is-taken-back", stopsClaiming},
}

// stopsClaiming is TakeBack on the fake clock of the suite, on which no lease
// runs out. The engines themselves use the real clock.
func stopsClaiming(t *testing.T, h Harness) {
	be, _ := newBackend(t, h) // the engines run on the real clock beside it
	takeBack(t, be, func(workflow.RunRef) {})
}

// TakeBack checks a worker that stops claiming while a step runs, and is then
// taken back into service. It is the case
// worker/stops-claiming-and-is-taken-back for a backend on its own clock, the
// one it uses in production: the step runs longer than its lease, so the lease
// has to be renewed in the store in real time, and another worker that asks for
// the run then gets none.
//
// Call it from a test beside the one that calls Suite, with an empty backend,
// since the clock of Suite only moves when a case moves it. It takes some
// seconds.
func TakeBack(t *testing.T, be backend.Backend) {
	r := &renewals{Backend: be, lease: takenBackLease, late: make(chan struct{})}
	takeBack(t, r, func(ref workflow.RunRef) {
		t.Helper()
		select {
		case <-r.late:
		case <-time.After(time.Minute):
			t.Fatal("no renewal of the running step's lease after its first one would have ended")
		}
		cs, _, err := be.Claim(t.Context(), backend.ClaimRequest{
			Node: "third", Max: 1, Lease: takenBackLease, LiveWithin: time.Minute,
			Flows: map[string]backend.ServedFlow{ref.Flow: {Versions: []backend.ServedVersion{{Version: 1}}}},
		})
		if err != nil || len(cs) != 0 {
			t.Fatalf("another worker claimed %d runs, %v; want none: the lease of the running step was renewed a moment ago", len(cs), err)
		}
	}, engine.Lease(takenBackLease))
}

// takenBackLease is the lease of TakeBack: short, since the case waits until it
// is over.
const takenBackLease = 1500 * time.Millisecond

// renewals is a backend that says when a lease was renewed later than the length
// of a lease after the first renewal.
type renewals struct {
	backend.Backend
	lease time.Duration
	mu    sync.Mutex
	first time.Time
	once  sync.Once
	late  chan struct{}
}

// Renew is the Renew of the backend. It closes late at the first renewal that
// comes a whole lease after the first one.
func (r *renewals) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	cancel, err := r.Backend.Renew(ctx, run, l, d)
	if err != nil {
		return cancel, err
	}
	now, err := r.Backend.Now(ctx)
	if err != nil {
		return cancel, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.first.IsZero() {
		r.first = now
	}
	if now.Sub(r.first) > r.lease {
		r.once.Do(func() { close(r.late) })
	}
	return cancel, nil
}

// takeBack is a deploy that is called off. The old process stops claiming, with
// no deadline (Drain): the step it runs ends where it runs, runs only once, and
// its lease is renewed all the while; new work waits. Another process on the
// same backend goes on as before. The old one then claims again through a second
// worker of its engine, which was made earlier and claims nothing until its
// Start. outlast is called while the step runs in the stopped worker, and the
// step ends after it.
func takeBack(t *testing.T, be backend.Backend, outlast func(workflow.RunRef), opts ...engine.Option) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var news broadcast
	opts = append([]engine.Option{engine.Poll(5 * time.Millisecond), engine.Observe(func(journal.Observed) { news.tell() })}, opts...)
	no := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	var calls atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	slow := workflow.Define("slow", func(c workflow.Ctx, _ int) (int, error) {
		return workflow.Run(c, "step", func(ctx context.Context) (int, error) {
			if calls.Add(1) == 1 {
				close(entered)
			}
			select {
			case <-release:
				return 1, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
	})
	quick := func(name string) workflow.Flow[int, int] {
		return workflow.Define(name, func(workflow.Ctx, int) (int, error) { return 1, nil })
	}
	mine, theirs := quick("mine"), quick("theirs")
	claims := &claims{Backend: be, none: make(chan struct{}), news: &news}
	eng, other := engine.New(claims, append(slices.Clone(opts), engine.Node("old"))...), engine.New(be, append(slices.Clone(opts), engine.Node("other"))...)
	run := func(w *engine.Worker) chan error {
		ended := make(chan error, 1)
		go func() { ended <- w.Start(ctx) }()
		return ended
	}
	first, second, peer := eng.Worker(), eng.Worker(), other.Worker()
	no("register", first.Register(slow, mine))
	no("register", second.Register(slow, mine))
	no("register", peer.Register(theirs))
	firstEnd, peerEnd := run(first), run(peer)
	start := func(fl workflow.Flow[int, int], on *engine.Engine) workflow.RunRef {
		t.Helper()
		hd, err := fl.Start(ctx, on, 1)
		no("start", err)
		return hd.Ref()
	}
	status := func(ref workflow.RunRef) workflow.RunStatus {
		t.Helper()
		row, err := be.Get(ctx, ref)
		no("get", err)
		return row.Status
	}
	done := func(what string, ref workflow.RunRef) {
		t.Helper()
		news.until(t, 20*time.Second, what+" is done", func() bool { return status(ref) == journal.RunDone })
	}
	long := start(slow, eng)
	<-entered
	drained := make(chan error, 1)
	go func() { drained <- first.Drain(context.Background()) }()
	select {
	case <-claims.none: // the worker asks for no run any more, and the claims before that are over
	case <-ctx.Done():
		t.Fatal("a worker that drains still asks for runs")
	}
	next := start(mine, eng)
	// one claim may have been under way before the run was there; the one after it was not
	over := claims.over.Load() + 2
	news.until(t, 20*time.Second, "a claim of the stopped worker beside a run that waits", func() bool { return claims.over.Load() >= over })
	done("the other process's run", start(theirs, other))
	if s := status(long); s != journal.RunRunning {
		t.Errorf("the running step's run is %s while its worker drains, want running", s)
	}
	outlast(long)
	close(release)
	no("drain", <-drained)
	no("the drained worker", <-firstEnd)
	if s, n := status(long), calls.Load(); s != journal.RunDone || n != 1 {
		t.Errorf("the run of the long step is %s after %d calls, want done after 1", s, n)
	}
	if s := status(next); s != journal.RunQueued {
		t.Errorf("a run started after the stop is %s, want queued: nobody claims", s)
	}
	secondEnd := run(second) // the deploy is called off
	done("the run that waited", next)
	no("drain", second.Drain(ctx))
	no("drain", peer.Drain(ctx))
	no("the second worker", <-secondEnd)
	no("the other process's worker", <-peerEnd)
}

// claims is a backend that says when a claim asks for no run, as those of a worker with
// free slots do once it drains. Its worker makes one claim after the other, so no
// earlier one is under way by then. It has no optional ability.
type claims struct {
	backend.Backend
	once sync.Once
	none chan struct{}
	over atomic.Int64 // claims that asked for no run and have returned
	news *broadcast   // told of each of them
}

// Claim is the Claim of the backend. It closes none before the first that asks for
// no run.
func (c *claims) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if req.Max == 0 {
		c.once.Do(func() { close(c.none) })
		defer func() { c.over.Add(1); c.news.tell() }()
	}
	return c.Backend.Claim(ctx, req)
}
