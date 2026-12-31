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
	*Backend
	method string
	how    misbehaviour
	hit    atomic.Bool
	armed  atomic.Bool // faults begin once the worker has started
	renews toldCount   // the renewals asked for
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
	f.renews.Add(1)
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
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), logTo(r.log), engine.Lease(lease), engine.GiveBackDelay(20*time.Millisecond))
	var effects atomic.Int32
	fl := workflow.Define("guard", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "charge", func(c context.Context) (out, error) {
			if method == "Renew" { // the body lasts until its lease is renewed, and after a renewal that failed until the next one
				from, more := be.renews.Load(), int64(1)
				if !be.hit.Load() && how != hangs {
					more = 2
				}
				if !within(c, waitMax, func() bool { return be.renews.Load() >= from+more }) {
					return out{}, errors.Join(errors.New("no renewal came"), c.Err())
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

func (f *faulty) Now(ctx context.Context) (time.Time, error) {
	if err := f.fault(ctx, "Now"); err != nil {
		return time.Time{}, err
	}
	return f.Backend.Now(ctx)
}

func (f *faulty) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	if err := f.fault(ctx, "Snapshot"); err != nil {
		return journal.Snapshot{}, err
	}
	return f.Backend.Snapshot(ctx, run)
}

func (f *faulty) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	if err := f.fault(ctx, "Put"); err != nil {
		return err
	}
	return f.Backend.Put(ctx, run, l, recs...)
}

func (f *faulty) Create(ctx context.Context, nr ...backend.NewRun) ([]backend.Created, error) {
	if err := f.fault(ctx, "Create"); err != nil {
		return nil, err
	}
	return f.Backend.Create(ctx, nr...)
}

func (f *faulty) FireDue(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
	if err := f.fault(ctx, "FireDue"); err != nil {
		return nil, err
	}
	return f.Backend.FireDue(ctx, n)
}

func (f *faulty) Advance(ctx context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (bool, error) {
	if err := f.fault(ctx, "Advance"); err != nil {
		return false, err
	}
	return f.Backend.Advance(ctx, flow, name, prev, next, tick, run)
}

// The schedule calls of the loop follow the same rule: a FireDue, Advance,
// tick Create or Now that fails, panics or hangs once fires every tick once,
// and the loop goes on.
func TestSchedulerMisbehaves(t *testing.T) {
	for _, method := range []string{"FireDue", "Advance", "Create", "Now"} {
		for _, how := range []misbehaviour{fails, panics, hangs} {
			t.Run(method+"/"+how.String(), func(t *testing.T) {
				t.Parallel()
				scheduleMisbehaves(t, method, how)
			})
		}
	}
}

func scheduleMisbehaves(t *testing.T, method string, how misbehaviour) {
	r := newFakeRig(t)
	be := &faulty{Backend: r.be, method: method, how: how}
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), logTo(r.log), engine.Clock(r.fk), engine.Lease(1500*time.Millisecond), engine.GiveBackDelay(time.Millisecond))
	fl := tickFlow("sch-guard")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	be.armed.Store(true)
	for range 5 {
		r.advance(time.Minute)
	}
	r.idle(r.eng)
	ticks := map[time.Time]bool{}
	for _, run := range r.runsOf("sch-guard") {
		if ticks[run.Tick] {
			t.Fatalf("tick %v started twice", run.Tick)
		}
		ticks[run.Tick] = true
	}
	if len(ticks) != 5 {
		t.Fatalf("%d ticks fired of 5", len(ticks))
	}
	if !be.hit.Load() {
		t.Fatalf("%s was never called", method)
	}
}

// childFaulty wraps memory; the child-start call it names (Create of a
// child, Deliver, Cancel) misbehaves once, the first time a pass makes it.
type childFaulty struct {
	*Backend
	method string
	how    misbehaviour
	hit    atomic.Bool
}

func (f *childFaulty) fault(ctx context.Context, method string) error {
	if method != f.method || !f.hit.CompareAndSwap(false, true) {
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

func (f *childFaulty) Create(ctx context.Context, nr ...backend.NewRun) ([]backend.Created, error) {
	if len(nr) > 0 && nr[0].Parent != nil {
		if err := f.fault(ctx, "Create"); err != nil {
			return nil, err
		}
	}
	return f.Backend.Create(ctx, nr...)
}

func (f *childFaulty) Deliver(ctx context.Context, run journal.RunID, sig journal.Record) ([]journal.Change, error) {
	if err := f.fault(ctx, "Deliver"); err != nil {
		return nil, err
	}
	return f.Backend.Deliver(ctx, run, sig)
}

func (f *childFaulty) Cancel(ctx context.Context, run journal.RunID) ([]journal.Change, error) {
	if err := f.fault(ctx, "Cancel"); err != nil {
		return nil, err
	}
	return f.Backend.Cancel(ctx, run)
}

// The backend calls a pass makes to start, signal and stop children follow
// the one rule too (guard.go): one that fails, panics or hangs gives the
// parent back, the parent ends as it would have, and each child runs once.
func TestChildCallsMisbehave(t *testing.T) {
	for _, method := range []string{"Create", "Deliver", "Cancel"} {
		for _, how := range []misbehaviour{fails, panics, hangs} {
			t.Run(method+"/"+how.String(), func(t *testing.T) {
				t.Parallel()
				childMisbehaves(t, method, how)
			})
		}
	}
}

func childMisbehaves(t *testing.T, method string, how misbehaviour) {
	r := newRig(t)
	be := &childFaulty{Backend: r.be, method: method, how: how}
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), logTo(r.log), engine.Lease(1500*time.Millisecond), engine.GiveBackDelay(20*time.Millisecond))
	var effects atomic.Int32
	name := "gc-" + method + "-" + how.String()
	child := plain(name+"-child", &effects)
	slow := workflow.Define(name+"-slow", func(ctx workflow.Ctx, v in) (out, error) {
		return out{}, workflow.Sleep(ctx, "long", time.Hour)
	})
	parent := workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		switch method {
		case "Deliver": // an empty group is done at once, by a delivery to the parent
			g, err := workflow.Spawn(ctx, "none", child, []in{})
			if err != nil {
				return out{}, err
			}
			_, err = workflow.Wait(ctx, "all", g.Done())
			return out{N: 5}, err
		case "Cancel": // the call's timeout asks the child to stop
			_, err := workflow.Call(ctx, "slow", slow, v, workflow.Timeout(100*time.Millisecond))
			if err == nil {
				return out{}, errors.New("the slow child did not time out")
			}
			return out{N: 6}, nil
		}
		return workflow.Call(ctx, "child", child, v)
	})
	r.worker(r.eng, defs(parent, child, slow))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.Result(r.ctx)
	if err != nil {
		t.Fatalf("parent: %v (log %s)", err, r.log.String())
	}
	want := map[string]int{"Create": 1, "Deliver": 5, "Cancel": 6}[method]
	if got.N != want {
		t.Fatalf("parent %+v, want N=%d", got, want)
	}
	if method == "Create" && effects.Load() != 1 {
		t.Fatalf("%d child effects, want 1", effects.Load())
	}
	if !be.hit.Load() {
		t.Fatalf("%s was never called by a pass", method)
	}
}

// An interceptor that recovers a panic from next and calls next again gets
// an error back, never a success with an empty ref.
func TestStartReentryAfterPanic(t *testing.T) {
	retry := func(ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (ref workflow.RunRef, err error) {
		func() {
			defer func() { _ = recover() }()
			ref, err = next(ctx, req)
		}()
		return next(ctx, req)
	}
	r := newRig(t)
	be := &faulty{Backend: r.be, method: "Create", how: panics}
	be.armed.Store(true)
	r.eng = engine.New(be, engine.InterceptStart(retry))
	var n atomic.Int32
	fl := plain("reentry-panic", &n)
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "a"}); err == nil {
		t.Fatal("a start whose first entry panicked reported success")
	}
}
