package engine_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// misbehaviour is what a faulty Backend method does on its first call.
type misbehaviour int

const (
	fails misbehaviour = iota
	panics
	hangs
	twice // the call is sent to the store twice (Settle only)
)

func (m misbehaviour) String() string { return [...]string{"fails", "panics", "hangs", "twice"}[m] }

// faulty wraps memory; the method it names misbehaves on its first call.
type faulty struct {
	*memory.Backend
	method string
	how    misbehaviour
	hit    atomic.Bool
	armed  atomic.Bool // faults begin once the worker has started
}

// fault reports whether this call misbehaves, and does what fails, panics
// and hangs do.
func (f *faulty) fault(ctx context.Context, method string) error {
	if method != f.method || f.how == twice || !f.armed.Load() || !f.hit.CompareAndSwap(false, true) {
		return nil
	}
	switch f.how {
	case panics:
		panic("backend broke in " + method)
	case hangs:
		<-ctx.Done()
		return ctx.Err()
	}
	return fmt.Errorf("%s: store unreachable", method)
}

func (f *faulty) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if err := f.fault(ctx, "Claim"); err != nil {
		return nil, nil, err
	}
	return f.Backend.Claim(ctx, req)
}

func (f *faulty) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if err := f.fault(ctx, "Renew"); err != nil {
		return false, err
	}
	return f.Backend.Renew(ctx, run, l, d)
}

func (f *faulty) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if err := f.fault(ctx, "Settle"); err != nil {
		return nil, err
	}
	cs, err := f.Backend.Settle(ctx, l, s)
	if f.method == "Settle" && f.how == twice && f.armed.Load() && f.hit.CompareAndSwap(false, true) {
		if _, again := f.Backend.Settle(ctx, l, s); !errors.Is(again, journal.ErrLeaseLost) {
			return nil, fmt.Errorf("a second settle under one lease was taken: %v", again)
		}
	}
	return cs, err
}

func (f *faulty) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	if err := f.fault(ctx, "Admit"); err != nil {
		return false, nil, err
	}
	return f.Backend.Admit(ctx, a)
}

// The engine's rule for calls into code it does not own (guard.go): a
// Backend method that fails, panics or hangs on its first call, or a settle
// sent twice, changes no run's outcome, runs no saved effect twice and
// leaves the worker alive for the next run.
func TestBackendMisbehaves(t *testing.T) {
	rows := []struct {
		method string
		hows   []misbehaviour
	}{
		{"Claim", []misbehaviour{fails, panics, hangs}},
		{"Renew", []misbehaviour{fails, panics, hangs}},
		{"Settle", []misbehaviour{fails, panics, hangs, twice}},
		{"Admit", []misbehaviour{fails, panics, hangs}},
		{"Put", []misbehaviour{fails, panics, hangs}},
		{"Now", []misbehaviour{fails, panics, hangs}},
	}
	for _, row := range rows {
		for _, how := range row.hows {
			t.Run(row.method+"/"+how.String(), func(t *testing.T) {
				t.Parallel()
				misbehave(t, row.method, how)
			})
		}
	}
}

func misbehave(t *testing.T, method string, how misbehaviour) {
	const lease = 1500 * time.Millisecond
	r := newRig(t)
	be := &faulty{Backend: r.be, method: method, how: how}
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Lease(lease), engine.GiveBackDelay(20*time.Millisecond))
	var effects atomic.Int32
	fl := workflow.Define("guard", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "charge", func(c context.Context) (out, error) {
			if method == "Renew" { // long enough for a renewal at lease/3
				select {
				case <-time.After(lease / 2):
				case <-c.Done():
					return out{}, c.Err()
				}
			}
			return out{N: int(effects.Add(1))}, nil
		})
	}).LimitBy(1, func(v in) string { return "guard:" + v.ID })
	r.worker(r.eng, defs(fl))
	r.idle(r.eng)
	be.armed.Store(true)
	for i, id := range []string{"a", "b"} {
		h, err := fl.Start(r.ctx, r.eng, in{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		got, err := h.Result(r.ctx)
		if err != nil || got.N != i+1 {
			t.Fatalf("run %s: %+v, %v; want N=%d (one effect per run)", id, got, err, i+1)
		}
	}
	if n := effects.Load(); n != 2 {
		t.Fatalf("%d effects for two runs", n)
	}
	if how != twice && !be.hit.Load() {
		t.Fatalf("%s was never called", method)
	}
}

// A StartInterceptor that calls next twice starts one run: the second entry
// gets the first's ref back.
func TestStartInterceptorReentry(t *testing.T) {
	twiceNext := func(ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		first, err := next(ctx, req)
		if err != nil {
			return first, err
		}
		second, err := next(ctx, req)
		if second != first {
			t.Errorf("second entry %v, first %v", second, first)
		}
		return second, err
	}
	r := newRig(t, engine.InterceptStart(twiceNext))
	var n atomic.Int32
	fl := plain("reentry", &n)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "reentry"})
	if err != nil || len(p.Runs) != 1 || n.Load() != 1 {
		t.Fatalf("%d runs, %d effects, %v; want one of each", len(p.Runs), n.Load(), err)
	}
}

// A StartInterceptor that panics on a Call's child gives the parent back;
// the worker lives on, and the next pass starts the child once.
func TestChildInterceptorPanics(t *testing.T) {
	var broke atomic.Bool
	panicky := func(ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		if req.Parent.ID != "" && broke.CompareAndSwap(false, true) {
			panic("interceptor broke on a child")
		}
		return next(ctx, req)
	}
	r := newRig(t, engine.InterceptStart(panicky), engine.GiveBackDelay(20*time.Millisecond))
	var n atomic.Int32
	child := plain("ip-child", &n)
	parent := workflow.Define("ip-parent", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Call(ctx, "child", child, v)
	})
	r.worker(r.eng, defs(parent, child))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); err != nil || got.N != 1 {
		t.Fatalf("result %+v, %v", got, err)
	}
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "ip-child"})
	if err != nil || len(p.Runs) != 1 || !broke.Load() {
		t.Fatalf("%d children, %v, panicked %v", len(p.Runs), err, broke.Load())
	}
}
