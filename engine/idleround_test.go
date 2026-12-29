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
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// A pass of one worker starts a run only another serves, which Idle had
// already found quiet: whichever of them is asked first.
func TestIdleOverSeveralWorkers(t *testing.T) {
	for _, servesNextFirst := range []bool{true, false} {
		r := newRig(t)
		var done atomic.Bool
		next := workflow.Define("next", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Run(ctx, "s", func(context.Context) (string, error) {
				time.Sleep(100 * time.Millisecond)
				done.Store(true)
				return "x", nil
			})
		})
		first := workflow.Define("first", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Run(ctx, "s", func(c context.Context) (string, error) {
				time.Sleep(50 * time.Millisecond)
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
		r.idle(r.eng)
		if !done.Load() {
			t.Errorf("next served first %v: Idle returned with work due or executing", servesNextFirst)
		}
	}
}

// failing is a backend whose first claims, or first looks for due schedules,
// fail.
type failing struct {
	*memory.Backend
	claims, fires, advances atomic.Int64
}

var errReset = errors.New("connection reset")

func (f *failing) Claim(ctx context.Context, q engine.ClaimRequest) ([]engine.Claimed, []journal.Change, error) {
	if f.claims.Add(-1) >= 0 {
		return nil, nil, errReset
	}
	return f.Backend.Claim(ctx, q)
}

func (f *failing) FireDue(ctx context.Context, n int) ([]engine.ScheduleRow, error) {
	if f.fires.Add(-1) >= 0 {
		return nil, errReset
	}
	return f.Backend.FireDue(ctx, n)
}

func (f *failing) Advance(ctx context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (bool, error) {
	if f.advances.Add(-1) >= 0 {
		return false, errReset
	}
	return f.Backend.Advance(ctx, flow, name, prev, next, tick, run)
}

// A look for work that failed found nothing out: Idle waits for one that did
// not, and says what failed when its ctx ends first.
func TestIdleWaitsOutAFailedLook(t *testing.T) {
	const always = 1 << 40
	for name, fail := range map[string]func(f *failing, n int64){
		"claim":    func(f *failing, n int64) { f.claims.Store(n) },
		"schedule": func(f *failing, n int64) { f.fires.Store(n) },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			f := &failing{Backend: memory.New()}
			e := engine.New(f, engine.Poll(10*time.Millisecond), engine.Log(newRig(t).log))
			var ran atomic.Bool
			fl := workflow.Define("f", func(workflow.Ctx, string) (string, error) { ran.Store(true); return "", nil })
			w := e.Worker()
			if err := w.Register(fl); err != nil {
				t.Fatal(err)
			}
			if _, err := fl.Start(ctx, e, "x"); err != nil {
				t.Fatal(err)
			}
			fail(f, 5)
			wctx, stop := context.WithCancel(ctx)
			end := make(chan struct{})
			go func() { defer close(end); _ = w.Start(wctx) }()
			defer func() { stop(); recv(t, end, "the worker to stop") }()
			if err := e.Idle(ctx); err != nil {
				t.Fatal(err)
			}
			if left := max(f.claims.Load(), f.fires.Load()); !ran.Load() || left > 0 {
				t.Errorf("Idle returned: the due run ran %v, looks left to fail %d", ran.Load(), left)
			}
			fail(f, always)
			short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			if err := e.Idle(short); !errors.Is(err, errReset) || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "look for work") {
				t.Errorf("Idle over a backend that always fails: %v", err)
			}
		})
	}
}

// A tick that failed is still due, so Idle waits for the step that moves its
// schedule.
func TestIdleWaitsOutAFailedTick(t *testing.T) {
	r := newFakeRig(t)
	f := &failing{Backend: r.be}
	r.eng = engine.New(f, engine.Clock(r.fk), engine.Log(r.log))
	fl := tickFlow("idle-tick")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	f.advances.Store(500) // more than the steps the tick's own run takes
	r.advance(time.Minute)
	if left := f.advances.Load(); left > 0 || len(r.runsOf("idle-tick")) != 1 {
		t.Errorf("Idle returned with the tick still due: %d tries left to fail, %d runs", left, len(r.runsOf("idle-tick")))
	}
}

// looks is a backend that tells when a claim begins.
type looks struct {
	*memory.Backend
	begun atomic.Int64
}

func (b *looks) Claim(ctx context.Context, q engine.ClaimRequest) ([]engine.Claimed, []journal.Change, error) {
	b.begun.Add(1)
	return b.Backend.Claim(ctx, q)
}

// Once Idle returned on a fake clock no worker looks for work by itself: a
// clock moved then never jumps past a claim under way, which would take the
// lease of the run it claims with it and leave that run running.
func TestIdleLeavesNoLookUnderWay(t *testing.T) {
	for _, workers := range []int{1, 3} {
		r := newFakeRig(t)
		b := &looks{Backend: r.be}
		r.eng = engine.New(b, engine.Clock(r.fk), engine.Log(r.log))
		fl := tickFlow("still")
		for range workers {
			r.worker(r.eng, defs(fl))
		}
		for i := range 300 {
			if _, err := fl.Start(r.ctx, r.eng, in{ID: strconv.Itoa(i)}); err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			n := b.begun.Load()
			time.Sleep(time.Millisecond) // a look left behind begins in this time
			if more := b.begun.Load() - n; more != 0 {
				t.Fatalf("%d workers, call %d: %d looks began after Idle returned", workers, i, more)
			}
		}
	}
}

// slowFor is a backend whose claims for one flow take a while.
type slowFor struct {
	*memory.Backend
	flow string
}

func (b slowFor) Claim(ctx context.Context, q engine.ClaimRequest) ([]engine.Claimed, []journal.Change, error) {
	if _, ok := q.Flows[b.flow]; ok {
		time.Sleep(30 * time.Millisecond)
	}
	return b.Backend.Claim(ctx, q)
}

// A pass that ran before Idle was called starts a run for a worker already
// found quiet, whose claim has not come back when the pass's own worker is.
func TestIdleAfterAPassThatWasRunning(t *testing.T) {
	r := newRig(t)
	r.eng = engine.New(slowFor{r.be, "next"}, engine.Poll(5*time.Millisecond), engine.Log(r.log))
	entered := make(chan struct{})
	var done atomic.Bool
	next := workflow.Define("next", func(workflow.Ctx, string) (string, error) { done.Store(true); return "", nil })
	first := workflow.Define("first", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Run(ctx, "s", func(c context.Context) (string, error) {
			close(entered)
			time.Sleep(200 * time.Millisecond)
			_, err := next.Start(c, r.eng, "x")
			return "", err
		})
	})
	r.worker(r.eng, []workflow.Definition{next})
	r.worker(r.eng, []workflow.Definition{first})
	if _, err := first.Start(r.ctx, r.eng, "x"); err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the step")
	r.idle(r.eng)
	if !done.Load() {
		t.Error("Idle returned while the run the pass started was due")
	}
}
