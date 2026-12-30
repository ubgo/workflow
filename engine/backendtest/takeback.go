package backendtest

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("worker/stops-claiming-and-is-taken-back", TakeBack)
}

// TakeBack is a deploy that is called off. It is a case of Suite, and exported for
// a backend whose suite runs on a fake clock: on the real one the step also
// outlasts its lease. The old process stops claiming with
// no deadline (Drain): its running step ends where it runs, once, under a lease
// it renews all the while, and new work waits. Another process on the same
// backend goes on as before. The old one then claims again through a second
// worker of its engine, which was made earlier and claims nothing until its
// Start: so a process may also begin in the stopped state.
func TakeBack(t *testing.T, h Harness) {
	f := newFixture(t, h)
	ctx, cancel := context.WithTimeout(f.ctx, time.Minute)
	defer cancel()
	opts := []engine.Option{engine.Poll(5 * time.Millisecond)}
	step := time.Duration(0)
	if f.real { // the step lasts longer than its lease
		opts, step = append(opts, engine.Lease(1500*time.Millisecond)), 2500*time.Millisecond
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
	eng, other := engine.New(f.be, append(opts, engine.Node("old"))...), engine.New(f.be, append(opts, engine.Node("other"))...)
	run := func(w *engine.Worker) chan error {
		ended := make(chan error, 1)
		go func() { ended <- w.Start(ctx) }()
		return ended
	}
	first, second, peer := eng.Worker(), eng.Worker(), other.Worker()
	f.no("register", first.Register(slow, mine))
	f.no("register", second.Register(slow, mine))
	f.no("register", peer.Register(theirs))
	firstEnd, peerEnd := run(first), run(peer)
	start := func(fl workflow.Flow[int, int], on *engine.Engine) workflow.RunRef {
		t.Helper()
		hd, err := fl.Start(ctx, on, 1)
		f.no("start", err)
		return hd.Ref()
	}
	status := func(ref workflow.RunRef) workflow.RunStatus {
		t.Helper()
		row, err := f.be.Get(ctx, ref)
		f.no("get", err)
		return row.Status
	}
	done := func(what string, ref workflow.RunRef) {
		t.Helper()
		poll(t, 20*time.Second, what+" is done", func() bool { return status(ref) == journal.RunDone })
	}
	long := start(slow, eng)
	<-entered
	over := time.Now().Add(step)
	drained := make(chan error, 1)
	noEnd := &askedCtx{Context: context.Background(), asked: make(chan struct{})}
	go func() { drained <- first.Drain(noEnd) }()
	<-noEnd.asked                                         // from here on the worker begins no claim
	done("the other process's run", start(theirs, other)) // and one it had begun is over
	next := start(mine, eng)
	done("the other process's second run", start(theirs, other))
	if s := status(long); s != journal.RunRunning {
		t.Errorf("the running step's run is %s while its worker drains, want running", s)
	}
	<-time.After(time.Until(over)) // outlast the lease
	close(release)
	f.no("drain", <-drained)
	f.no("the drained worker", <-firstEnd)
	if s, n := status(long), calls.Load(); s != journal.RunDone || n != 1 {
		t.Errorf("the run of the long step is %s after %d calls, want done after 1", s, n)
	}
	if s := status(next); s != journal.RunQueued {
		t.Errorf("a run started after the stop is %s, want queued: nobody claims", s)
	}
	secondEnd := run(second) // the deploy is called off
	done("the run that waited", next)
	f.no("drain", second.Drain(ctx))
	f.no("drain", peer.Drain(ctx))
	f.no("the second worker", <-secondEnd)
	f.no("the other process's worker", <-peerEnd)
}

// askedCtx never ends, and says when it is first asked whether it did: Drain
// asks once it has stopped the claims.
type askedCtx struct {
	context.Context
	once  sync.Once
	asked chan struct{}
}

func (c *askedCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.asked) })
	return nil
}
