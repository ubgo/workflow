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

// childFaulty wraps memory; the child-start call it names (Create of a
// child, Deliver, Cancel) misbehaves once, the first time a pass makes it.
type childFaulty struct {
	*memory.Backend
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
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Lease(1500*time.Millisecond), engine.GiveBackDelay(20*time.Millisecond))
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
