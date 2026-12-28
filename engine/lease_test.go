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
	"github.com/ubgo/workflow/memory"
)

// renewer wraps memory and answers the first pass's renewals with fn.
type renewer struct {
	*memory.Backend
	first atomic.Bool // set while the first pass runs
	calls atomic.Int32
	fn    func(ctx context.Context) error
}

func (r *renewer) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if r.first.Load() {
		r.calls.Add(1)
		return false, r.fn(ctx)
	}
	return r.Backend.Renew(ctx, run, l, d)
}

// blocking is a flow whose first pass waits for its ctx to end and reports
// how long it ran; later passes return at once.
func blocking(name string, be *renewer, ran chan<- time.Duration) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "one", func(c context.Context) (out, error) {
			if !be.first.Load() {
				return out{N: 1}, nil
			}
			t0 := time.Now()
			<-c.Done()
			be.first.Store(false)
			ran <- time.Since(t0)
			return out{}, c.Err()
		})
	})
}

func leaseRig(t *testing.T, fn func(context.Context) error, lease time.Duration) (*rig, *renewer, chan time.Duration, workflow.Flow[in, out]) {
	t.Helper()
	r := newRig(t, engine.Lease(lease), engine.GiveBackDelay(20*time.Millisecond))
	be := &renewer{Backend: r.be, fn: fn}
	be.first.Store(true)
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Lease(lease), engine.GiveBackDelay(20*time.Millisecond))
	ran := make(chan time.Duration, 1)
	fl := blocking("lease", be, ran)
	r.worker(r.eng, defs(fl))
	return r, be, ran, fl
}

// A renewal that hangs (a store cut off by the network) does not keep the
// pass alive: the holder fences itself before the lease ends (6.5).
func TestLeaseFenceWhileRenewHangs(t *testing.T) {
	const lease = 1500 * time.Millisecond
	hang := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	r, _, ran, fl := leaseRig(t, hang, lease)
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-ran:
		if d >= lease {
			t.Fatalf("the pass ran %v, past the lease %v", d, lease)
		}
	case <-time.After(3 * lease):
		t.Fatal("the pass was not fenced while its renewal hung")
	}
	if got, err := h.Result(r.ctx); err != nil || got.N != 1 {
		t.Fatalf("result %+v, %v", got, err)
	}
}

// A renewal the store refuses at once is retried every lease/12, not in a
// tight loop, until the fence.
func TestLeaseRenewBacksOff(t *testing.T) {
	const lease = 1200 * time.Millisecond
	refuse := func(context.Context) error { return errors.New("connection refused") }
	r, be, ran, fl := leaseRig(t, refuse, lease)
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "a"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ran:
	case <-time.After(3 * lease):
		t.Fatal("the pass was not fenced")
	}
	if n := be.calls.Load(); n < 2 || n > 10 {
		t.Fatalf("%d renewals in the first pass, want a few spaced lease/12 apart", n)
	}
}

// An observer that panics on a run's end is logged; the worker lives on.
func TestObserverPanicAfterSettle(t *testing.T) {
	obs := func(o journal.Observed) {
		if o.Status == journal.RunDone {
			panic("observer broke on done")
		}
	}
	r := newRig(t, engine.Observe(obs))
	var n atomic.Int32
	fl := plain("obsdone", &n)
	r.worker(r.eng, defs(fl))
	for i, id := range []string{"a", "b"} {
		h, err := fl.Start(r.ctx, r.eng, in{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := h.Result(r.ctx); err != nil || got.N != i+1 {
			t.Fatalf("run %s: %+v, %v", id, got, err)
		}
	}
	r.eventually("the panic logged", func() bool { return strings.Contains(r.log.String(), "observer panicked") })
}
