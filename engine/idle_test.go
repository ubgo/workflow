package engine_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Idle never misses the loop's step: a step that ends between Idle's wake and its
// wait still wakes it, or a call here would hang until its ctx ends.
func TestIdleNoLostWakeup(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("idle-race")
	w := r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	for i := range 20000 {
		ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
		err := w.Idle(ctx)
		cancel()
		if err != nil {
			t.Fatalf("Idle call %d: %v", i, err)
		}
	}
}

// A pass of one worker starts a run only another serves, which Idle had
// already found quiet: whichever of them is asked first.
func TestIdleOverSeveralWorkers(t *testing.T) {
	for _, servesNextFirst := range []bool{true, false} {
		r, b := newLooksRig(t)
		var done atomic.Bool
		asked := make(chan struct{})
		// Idle was asked, and each worker looked a few times since: an Idle that
		// does not see the work under way has returned, or taken a worker for quiet.
		looked := func(c context.Context) { hold(t, asked); b.more(c, 3, "n", "n/2") }
		next := workflow.Define("next", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Run(ctx, "s", func(c context.Context) (string, error) {
				looked(c)
				done.Store(true)
				return "x", nil
			})
		})
		first := workflow.Define("first", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Run(ctx, "s", func(c context.Context) (string, error) {
				looked(c)
				_, err := next.Start(c, r.eng, "x")
				return "", err
			})
		})
		order := []workflow.Definition{first, next}
		if servesNextFirst {
			order = []workflow.Definition{next, first}
		}
		for _, d := range order {
			r.worker(r.eng, []workflow.Definition{d})
		}
		if _, err := first.Start(r.ctx, r.eng, "x"); err != nil {
			t.Fatal(err)
		}
		close(asked)
		r.idle(r.eng)
		if !done.Load() {
			t.Errorf("next served first %v: Idle returned with work due or executing", servesNextFirst)
		}
	}
}

var errReset = errors.New("connection reset")

// failing is be with a method that fails as long as left is above 0, and takes
// one off it at each call.
func failing(be *Backend, method string) (h *hooked, left *atomic.Int64) {
	left = new(atomic.Int64)
	return &hooked{Backend: be, before: func(_ context.Context, m string) error {
		if m == method && left.Add(-1) >= 0 {
			return errReset
		}
		return nil
	}}, left
}

// A look for work that failed found nothing out: Idle waits for one that did
// not, and says what failed when its ctx ends first.
func TestIdleWaitsOutAFailedLook(t *testing.T) {
	const always = 1 << 40
	for name, method := range map[string]string{"claim": "Claim", "schedule": "FireDue"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			r := newRig(t)
			be, left := failing(r.be, method)
			e := r.engineOn(be)
			var ran atomic.Bool
			fl := workflow.Define("f", func(workflow.Ctx, string) (string, error) { ran.Store(true); return "", nil })
			w := e.Worker()
			if err := w.Register(fl); err != nil {
				t.Fatal(err)
			}
			if _, err := fl.Start(ctx, e, "x"); err != nil {
				t.Fatal(err)
			}
			left.Store(5)
			wctx, stop := context.WithCancel(ctx)
			end := make(chan struct{})
			go func() { defer close(end); _ = w.Start(wctx) }()
			defer func() { stop(); recv(t, end, "the worker to stop") }()
			if err := e.Idle(ctx); err != nil {
				t.Fatal(err)
			}
			if n := left.Load(); !ran.Load() || n > 0 {
				t.Errorf("Idle returned: the due run ran %v, looks left to fail %d", ran.Load(), n)
			}
			left.Store(always)
			short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			if err := e.Idle(short); !errors.Is(err, errReset) || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "look for work") {
				t.Errorf("Idle over a backend that always fails: %v", err)
			}
		})
	}
}

// While the backend is down, Idle rests before it asks for each new look, and the
// worker looks at nothing meanwhile.
func TestIdleRestsBetweenFailedLooks(t *testing.T) {
	r := newFakeRig(t)
	be, left := failing(r.be, "Claim")
	r.eng = r.engineOn(be)
	rests := make(chan chan<- time.Time)
	engine.Rest(r.eng, func(time.Duration) <-chan time.Time {
		over := make(chan time.Time, 1)
		select {
		case rests <- over:
		case <-r.ctx.Done():
		}
		return over
	})
	left.Store(5) // one or two before the first rest, and one after each
	r.worker(r.eng, defs(tickFlow("rested")))
	done := make(chan error, 1)
	go func() { done <- r.eng.Idle(r.ctx) }()
	for n := 0; ; n++ {
		select {
		case over := <-rests:
			if looking := engine.Looking(r.eng); looking != 0 {
				t.Errorf("rest %d: the worker looks for work meanwhile", n)
			}
			over <- time.Time{}
		case err := <-done:
			if err != nil || n < 4 || n > 5 {
				t.Errorf("Idle rested %d times over 5 looks that failed, and said %v", n, err)
			}
			return
		}
	}
}

// Idle of a worker that nobody started ends with its ctx, and says why it waited.
func TestIdleNamesAWorkerNotStarted(t *testing.T) {
	r := newFakeRig(t)
	w := r.eng.Worker()
	ctx, cancel := context.WithCancel(r.ctx)
	cancel()
	for _, idle := range []func(context.Context) error{w.Idle, r.eng.Idle} {
		if err := idle(ctx); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "the worker was not started") {
			t.Errorf("Idle said %v", err)
		}
	}
}

// A tick that failed is still due, so Idle waits for the step that moves its
// schedule.
func TestIdleWaitsOutAFailedTick(t *testing.T) {
	r := newFakeRig(t)
	be, left := failing(r.be, "Advance")
	r.eng = engine.New(be, engine.Clock(r.fk), logTo(r.log))
	fl := tickFlow("idle-tick")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	left.Store(50) // more than the steps the tick's own run takes
	r.advance(time.Minute)
	if n := left.Load(); n > 0 || len(r.runsOf("idle-tick")) != 1 {
		t.Errorf("Idle returned with the tick still due: %d tries left to fail, %d runs", n, len(r.runsOf("idle-tick")))
	}
}

// Once Idle returned on a fake clock no worker looks for work by itself: a
// clock moved then never jumps past a claim under way, which would take the
// lease of the run it claims with it and leave that run running. A look that is
// still to come would not have begun yet, so the workers' own state is read too.
func TestIdleLeavesNoLookUnderWay(t *testing.T) {
	for _, workers := range []int{1, 3} {
		r := newFakeRig(t)
		fl := tickFlow("still")
		for range workers {
			r.worker(r.eng, defs(fl))
		}
		for i := range 300 {
			if _, err := fl.Start(r.ctx, r.eng, in{ID: strconv.Itoa(i)}); err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			if n, polls := engine.Looking(r.eng), r.fk.Pending(); n != 0 || polls != workers {
				t.Fatalf("%d workers, call %d: %d of them look, or are about to, after Idle returned, and %d wait for a poll", workers, i, n, polls)
			}
		}
	}
}

// slowFor is a backend on which, once slow is set, a claim of the node "n"
// takes as long as two looks of the node "n/2".
type slowFor struct {
	*looks
	slow atomic.Bool
}

func (b *slowFor) Claim(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if q.Node == "n" && b.slow.Load() {
		b.more(ctx, 2, "n/2")
	}
	return b.looks.Claim(ctx, q)
}

// A pass that ran before Idle was called starts a run for a worker already
// found quiet, whose claim has not come back when the pass's own worker is.
func TestIdleAfterAPassThatWasRunning(t *testing.T) {
	r := newRig(t)
	b := &slowFor{looks: &looks{Backend: r.be}}
	r.eng = engine.New(b, engine.Poll(5*time.Millisecond), logTo(r.log), engine.Node("n"))
	entered := make(chan struct{})
	var done atomic.Bool
	asked := make(chan struct{})
	next := workflow.Define("next", func(workflow.Ctx, string) (string, error) { done.Store(true); return "", nil })
	first := workflow.Define("first", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Run(ctx, "s", func(c context.Context) (string, error) {
			close(entered)
			hold(t, asked)
			b.more(c, 3, "n", "n/2") // Idle was asked, and has found next's worker quiet
			b.slow.Store(true)
			_, err := next.Start(c, r.eng, "x")
			return "", err
		})
	})
	r.worker(r.eng, []workflow.Definition{next})  // the node n
	r.worker(r.eng, []workflow.Definition{first}) // the node n/2
	if _, err := first.Start(r.ctx, r.eng, "x"); err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the step")
	close(asked)
	r.idle(r.eng)
	if !done.Load() {
		t.Error("Idle returned while the run the pass started was due")
	}
}
