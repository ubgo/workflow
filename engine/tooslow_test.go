package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// tooSlow is a store's error for a write that was too big for its time.
func tooSlow() error {
	return fmt.Errorf("a write of 4.0 MiB failed after 30s: %w: %w", journal.ErrTooSlow, context.DeadlineExceeded)
}

// big is a flow whose one call has a result; ran counts how often its body began.
func big(name string, ran *atomic.Int32) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, _ in) (out, error) {
		ran.Add(1)
		return workflow.Run(ctx, "read", func(context.Context) (out, error) { return out{N: 7}, nil })
	})
}

// saysTheWayOut checks the error of a run that failed since a write was too big.
func saysTheWayOut(t *testing.T, err error, times int) {
	t.Helper()
	if err == nil {
		t.Fatal("the run ended done")
	}
	for _, want := range []string{fmt.Sprintf("%d passes", times), "4.0 MiB", "30s", "longer Lease", "a reference"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not say %q: %v", want, err)
		}
	}
}

// saysTheWorkWasDone checks that nobody can take the error for a refusal.
func saysTheWorkWasDone(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, workflow.ErrUnsaved) || workflow.IsPermanent(err) {
		t.Errorf("work whose result was too big to save: ErrUnsaved %v, permanent %v; want true, false (%v)", errors.Is(err, workflow.ErrUnsaved), workflow.IsPermanent(err), err)
	}
}

// A run whose end is too big for its time fails after MaxReclaims passes, and says why.
func TestAnEndTooBigForItsTimeFailsTheRun(t *testing.T) {
	r, ns := newRig(t), &notices{}
	var ran atomic.Int32
	be := &hooked{Backend: r.be, settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
		if s.Status == journal.RunDone {
			return nil, tooSlow()
		}
		_, err := r.be.Settle(ctx, l, s)
		return nil, err // a store that does not say what it changed
	}}
	h := wayStart(r, ns, be, big("end", &ran), in{}, engine.MaxReclaims(3))
	_, err := h.Result(r.ctx)
	saysTheWayOut(t, err, 3)
	saysTheWorkWasDone(t, err)
	if n := ran.Load(); n != 3 {
		t.Errorf("the body ran %d times, want 3", n)
	}
	ns.saw(r, passEnd{journal.PassSettled, journal.RunFailed})
	if got := ns.first(h.Ref().ID, journal.RunFailed); got.Err == nil || !strings.Contains(got.Err.Error(), "4.0 MiB") {
		t.Errorf("the notice of the failure has the error %+v", got.Err)
	}
}

// The same for the result of a call, which the pass saves before its end. A reset
// starts from that call, and the run goes on once the write gets through.
func TestAResultTooBigForItsTimeFailsTheRun(t *testing.T) {
	r, ns := newRig(t), &notices{}
	var ran atomic.Int32
	var fast atomic.Bool
	be := &hooked{Backend: r.be, put: func(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
		if hasOutput(recs) && !fast.Load() {
			return tooSlow()
		}
		return r.be.Put(ctx, run, l, recs...)
	}}
	h := wayStart(r, ns, be, big("result", &ran), in{}, engine.MaxReclaims(3))
	_, err := h.Result(r.ctx)
	saysTheWayOut(t, err, 3)
	saysTheWorkWasDone(t, err)
	if n := ran.Load(); n != 3 {
		t.Errorf("the body ran %d times, want 3", n)
	}
	v, err := r.be.View(r.ctx, h.Ref().ID)
	if err != nil || v.Anchor != "read#0" {
		t.Fatalf("a reset starts from %q, want the call (%v)", v.Anchor, err)
	}
	fast.Store(true)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: v.Anchor}); err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); err != nil || got.N != 7 {
		t.Errorf("after the reset: %+v, %v", got, err)
	}
}

func hasOutput(recs []journal.Record) bool {
	for _, rec := range recs {
		if len(rec.Output) > 0 {
			return true
		}
	}
	return false
}

// A database that is down also runs into the time of the write. That is no fault of
// the run, so it is tried until the database is back, more often than MaxReclaims.
func TestAnOutageDoesNotFailTheRun(t *testing.T) {
	r, ns := newRig(t), &notices{}
	var ran atomic.Int32
	be := &hooked{Backend: r.be, settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
		if s.Status == journal.RunDone && ran.Load() < 5 {
			return nil, fmt.Errorf("no answer after 30s: %w", context.DeadlineExceeded)
		}
		return r.be.Settle(ctx, l, s)
	}}
	h := wayStart(r, ns, be, big("outage", &ran), in{}, engine.MaxReclaims(2), engine.Lease(300*time.Millisecond))
	if got, err := h.Result(r.ctx); err != nil || got.N != 7 {
		t.Fatalf("%+v, %v; the body ran %d times", got, err, ran.Load())
	}
	if n := ran.Load(); n < 5 {
		t.Errorf("the body ran %d times, want 5 or more", n)
	}
}

// Passes that were too slow count only in a row: one that settles begins at 0 again.
func TestAPassThatSettlesEndsTheCountOfSlowWrites(t *testing.T) {
	r, ns := newRig(t), &notices{}
	var slow [2]atomic.Int32 // how often the result of each call was too slow
	be := &hooked{Backend: r.be, put: func(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
		for i, key := range []string{"one#0", "two#0"} {
			if hasOutput(recs) && recs[0].Key == key && slow[i].Add(1) <= 2 {
				return tooSlow()
			}
		}
		return r.be.Put(ctx, run, l, recs...)
	}}
	fl := workflow.Define("inarow", func(ctx workflow.Ctx, _ in) (out, error) {
		call := func(context.Context) (out, error) { return out{N: 7}, nil }
		if _, err := workflow.Run(ctx, "one", call); err != nil {
			return out{}, err
		}
		if err := workflow.Sleep(ctx, "nap", time.Millisecond); err != nil {
			return out{}, err
		}
		return workflow.Run(ctx, "two", call)
	})
	h := wayStart(r, ns, be, fl, in{}, engine.MaxReclaims(3))
	if got, err := h.Result(r.ctx); err != nil || got.N != 7 {
		t.Fatalf("%+v, %v", got, err)
	}
	if a, b := slow[0].Load(), slow[1].Load(); a != 3 || b != 3 {
		t.Errorf("the results were sent %d and %d times, want 3 each", a, b)
	}
}

// A big write can keep the renewals waiting until its pass has lost its lease. It is
// counted all the same, under the token the pass still has.
func TestASlowWriteThatOutlivesTheLeaseCounts(t *testing.T) {
	r, ns := newFakeRig(t), &notices{}
	putting, fenced := make(chan struct{}, 9), make(chan (<-chan struct{}), 9)
	be := &hooked{Backend: r.be,
		put: func(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
			if !hasOutput(recs) {
				return r.be.Put(ctx, run, l, recs...)
			}
			putting <- struct{}{}
			<-<-fenced
			return tooSlow()
		},
		renew: func(context.Context, workflow.RunID, journal.Lease, time.Duration) (bool, error) {
			return false, errors.New("the row is locked by the big write")
		},
	}
	fl := workflow.Define("late", func(ctx workflow.Ctx, _ in) (out, error) {
		fenced <- ctx.Done()
		return workflow.Run(ctx, "read", func(context.Context) (out, error) { return out{N: 7}, nil })
	})
	h := wayStart(r, ns, be, fl, in{}, engine.MaxReclaims(1), engine.Lease(30*time.Second))
	recv(t, putting, "the big write")
	r.fk.Advance(29 * time.Second) // past the fence; the store gives the run to nobody else yet
	_, err := h.Result(r.ctx)
	saysTheWayOut(t, err, 1)
}
