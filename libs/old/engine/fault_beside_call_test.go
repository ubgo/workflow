package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// besideFault is a flow with a charge at work in one branch while the other branch panics. The
// charge returns when it is answered, or when its ctx ends.
type besideFault struct {
	flow             workflow.Flow[in, out]
	began, answer    chan struct{}
	charged          atomic.Bool  // it was answered
	tries            atomic.Int32 // of the charge
	isMended, isOver atomic.Bool  // isMended: no branch panics; isOver: the ctx of the first try ended
}

func newBesideFault(opts ...workflow.DefineOption) *besideFault {
	f := &besideFault{began: make(chan struct{}), answer: make(chan struct{})}
	f.flow = workflow.Define("beside", func(ctx workflow.Ctx, _ in) (out, error) {
		pay := workflow.Go(ctx, func(ctx workflow.Ctx) (out, error) {
			return workflow.Run(ctx, "charge", func(ctx context.Context) (out, error) {
				if f.tries.Add(1) > 1 {
					return out{N: 2}, nil
				}
				close(f.began)
				select {
				case <-f.answer:
					f.charged.Store(true)
					return out{N: 1}, nil
				case <-ctx.Done():
					f.isMended.Store(true)
					f.isOver.Store(true)
					return out{}, ctx.Err()
				}
			})
		})
		other := workflow.Go(ctx, func(workflow.Ctx) (out, error) {
			if f.isMended.Load() {
				return out{}, nil
			}
			<-f.began
			panic("a nil map")
		})
		if _, err := other.Get(ctx); err != nil {
			return out{}, err
		}
		return pay.Get(ctx)
	}, opts...)
	return f
}

// stays reports that the run is not settled while the charge is at work, which the grace
// would allow long since.
func (f *besideFault) stays(t *testing.T, r *rig, ref workflow.RunRef) {
	t.Helper()
	recv(t, f.began, "the charge")
	if within(r.ctx, 200*time.Millisecond, func() bool { return r.status(ref) != workflow.StatusRunning }) {
		t.Fatalf("the run is %s while its charge is at work", r.status(ref))
	}
}

// chargeIs holds the status of the charge in the history.
func (f *besideFault) chargeIs(t *testing.T, r *rig, ref workflow.RunRef, want journal.Status) {
	t.Helper()
	v, err := r.be.Snapshot(r.ctx, ref.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range v.Records {
		if c.ID == "charge" && c.Status == want {
			return
		}
	}
	t.Errorf("the records are %+v, want a charge that is %s", v.Records, want)
}

// A run that is to fail beside a call at work is still cancelled: the cancel ends the ctx of
// the call, and nobody knows what became of it.
func TestACancelEndsTheWaitForACallBesideAFault(t *testing.T) {
	r := newRig(t, engine.Grace(10*time.Millisecond), engine.Lease(600*time.Millisecond))
	f := newBesideFault()
	r.worker(r.eng, defs(f.flow))
	h, err := f.flow.Start(r.ctx, r.eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	f.stays(t, r, h.Ref())
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); !errors.Is(err, workflow.ErrCancelled) || !f.isOver.Load() {
		t.Errorf("the run ended with %v (the call was told: %v), want cancelled", err, f.isOver.Load())
	}
	f.chargeIs(t, r, h.Ref(), journal.StatusRunning)
}

// So does the run's own Timeout. The run fails with the panic, which came first.
func TestTheRunsTimeoutEndsTheWaitForACallBesideAFault(t *testing.T) {
	r := newFakeRig(t, engine.Grace(10*time.Millisecond), engine.Lease(3*time.Hour))
	f := newBesideFault(workflow.Timeout(30 * time.Minute))
	r.worker(r.eng, defs(f.flow))
	h, err := f.flow.Start(r.ctx, r.eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	f.stays(t, r, h.Ref())
	r.fk.Advance(30 * time.Minute)
	if _, err := h.Result(r.ctx); err == nil || !strings.Contains(err.Error(), "a nil map") || !f.isOver.Load() {
		t.Errorf("the run ended with %v (the call was told: %v), want the panic", err, f.isOver.Load())
	}
	if got := r.status(h.Ref()); got != workflow.StatusFailed {
		t.Errorf("the run is %s, want failed", got)
	}
	f.chargeIs(t, r, h.Ref(), journal.StatusRunning)
}

// A pass that loses its lease in that wait settles nothing: the run is another worker's.
func TestALeaseLostInTheWaitForACallBesideAFaultSettlesNothing(t *testing.T) {
	var ns notices
	r := newFakeRig(t)
	f := newBesideFault()
	be := &hooked{Backend: r.be, renew: func(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
		if !f.isOver.Load() {
			return false, errors.New("no route to the store")
		}
		return r.be.Renew(ctx, run, l, d)
	}}
	eng := r.engineOn(be, engine.Grace(10*time.Millisecond), engine.Lease(30*time.Second), engine.Observe(ns.observe))
	r.worker(eng, defs(f.flow))
	h, err := f.flow.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	f.stays(t, r, h.Ref())
	r.fk.Advance(26 * time.Second) // the pass stops itself at 25 s, and the run is free at 30 s
	r.eventually("the first charge to be stopped", f.isOver.Load)
	r.eventually("the run to be done by a second pass", func() bool {
		if r.status(h.Ref()) == workflow.StatusDone {
			return true
		}
		r.fk.Advance(time.Second)
		return false
	})
	if n := f.tries.Load(); n != 2 {
		t.Errorf("the charge was made %d times, want once by each of the two passes", n)
	}
	for _, s := range ns.statuses(h.Ref().ID) {
		if s == journal.RunFailed {
			t.Errorf("the pass without a lease settled the run: %v", ns.statuses(h.Ref().ID))
		}
	}
}

// A parent hears of such a child only when the charge is answered, so its refund finds it.
func TestAParentHearsOfAFaultAfterTheCallBesideIt(t *testing.T) {
	r := newRig(t, engine.Grace(10*time.Millisecond))
	f := newBesideFault()
	refunds := make(chan bool, 1) // whether the charge was there
	parent := workflow.Define("parent", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Call(ctx, "pay", f.flow, v)
		if err == nil {
			return out{}, errors.New("setting: the child does not fail")
		}
		call, _ := workflow.LastCall(ctx)
		return workflow.Run(workflow.Compensating(ctx, call), "refund", func(context.Context) (out, error) {
			refunds <- f.charged.Load()
			return out{}, nil
		})
	})
	r.worker(r.eng, defs(parent, f.flow))
	h, err := parent.Start(r.ctx, r.eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, f.began, "the charge")
	if within(r.ctx, 200*time.Millisecond, func() bool { return len(refunds) > 0 }) {
		t.Error("the parent gave back a charge that was at work")
	}
	close(f.answer)
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if !recv(t, refunds, "the refund") {
		t.Error("the refund came before the charge was answered")
	}
}
