package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// startsKids is a store whose Create of children is kids; every other start goes through.
func startsKids(r *rig, kids func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error)) *hooked {
	return &hooked{Backend: r.be, create: func(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
		if runs[0].Parent == nil {
			return r.be.Create(ctx, runs...)
		}
		return kids(ctx, runs)
	}}
}

// asker is a flow that calls a child, which no worker of this test needs to know.
func asker(name string, ran *atomic.Int32) (parent, child workflow.Flow[in, out]) {
	child = workflow.Define(name+"-kid", func(workflow.Ctx, in) (out, error) { return out{N: 7}, nil })
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		ran.Add(1)
		return workflow.Call(ctx, "ask", child, v)
	}), child
}

// A run whose child has an input too big for its time fails after MaxReclaims passes,
// as with a result. A reset starts from the call that starts the child.
func TestAChildsInputTooBigForItsTimeFailsTheRun(t *testing.T) {
	r, ns := newRig(t), &notices{}
	var ran atomic.Int32
	var fast atomic.Bool
	be := startsKids(r, func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
		if !fast.Load() {
			return nil, tooSlow()
		}
		return r.be.Create(ctx, runs...)
	})
	parent, child := asker("asks", &ran)
	h := wayStart(r, ns, be, parent, in{}, engine.MaxReclaims(3))
	_, err := h.Result(r.ctx)
	saysTheWayOut(t, err, 3)
	if n := ran.Load(); n != 3 {
		t.Errorf("the body ran %d times, want 3", n)
	}
	v, err := r.be.View(r.ctx, h.Ref().ID)
	if err != nil || v.Anchor != "ask#0" {
		t.Fatalf("a reset starts from %q, want the call (%v)", v.Anchor, err)
	}
	fast.Store(true)
	r.worker(r.eng, defs(child))
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: v.Anchor}); err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); err != nil || got.N != 7 {
		t.Errorf("after the reset: %+v, %v", got, err)
	}
}

// A database that is down while a child starts is no fault of the run: it is tried
// more often than MaxReclaims.
func TestAnOutageAtTheStartOfAChildDoesNotFailTheRun(t *testing.T) {
	r, ns := newRig(t), &notices{}
	var ran atomic.Int32
	be := startsKids(r, func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
		if ran.Load() < 5 {
			return nil, fmt.Errorf("no answer after 30s: %w", context.DeadlineExceeded)
		}
		return r.be.Create(ctx, runs...)
	})
	parent, child := asker("dark", &ran)
	r.worker(r.engine(), defs(child))
	h := wayStart(r, ns, be, parent, in{}, engine.MaxReclaims(2))
	if got, err := h.Result(r.ctx); err != nil || got.N != 7 {
		t.Fatalf("%+v, %v; the body ran %d times", got, err, ran.Load())
	}
}

// judged answers as a store does whose write is still on its way when its ctx ends: the
// time was too short when it ended for a deadline, and says nothing when somebody
// stopped the write.
func judged(ctx context.Context) error {
	if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return tooSlow()
	}
	return ctx.Err()
}

// The start of a child holds the row of its parent, so no renewal gets through, and the
// pass is stopped before the store gives up. That counts too, and the store can tell it
// from a host that stops.
func TestAStartOfAChildThatOutlivesTheLeaseCounts(t *testing.T) {
	r, ns := newFakeRig(t), &notices{}
	starting := make(chan struct{}, 9)
	be := startsKids(r, func(ctx context.Context, _ []backend.NewRun) ([]backend.Created, error) {
		starting <- struct{}{}
		<-ctx.Done()
		return nil, judged(ctx)
	})
	be.renew = func(context.Context, workflow.RunID, journal.Lease, time.Duration) (bool, error) {
		return false, errors.New("the row is locked by the start of the child")
	}
	var ran atomic.Int32
	parent, _ := asker("latekid", &ran)
	h := wayStart(r, ns, be, parent, in{}, engine.MaxReclaims(1), engine.Lease(30*time.Second))
	recv(t, starting, "the start of the child")
	r.fk.Advance(29 * time.Second) // past the fence; the store gives the run to nobody else yet
	_, err := h.Result(r.ctx)
	saysTheWayOut(t, err, 1)
	if errors.Is(err, workflow.ErrUnsaved) {
		t.Errorf("a child that never started counts as work that was done: %v", err)
	}
}

// A worker that stops during the start of a child counts nothing, and the next one goes
// on, though one such pass would be enough to fail the run. The store can tell such a
// stop from a time that is up. One that calls the write too big all the same does no harm.
func TestAWorkerThatStopsDuringTheStartOfAChildCountsNothing(t *testing.T) {
	r := newRig(t)
	starting := make(chan struct{}, 9)
	var stops atomic.Bool
	be := startsKids(r, func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
		if !stops.CompareAndSwap(false, true) {
			return r.be.Create(ctx, runs...)
		}
		starting <- struct{}{}
		<-ctx.Done()
		if errors.Is(judged(ctx), journal.ErrTooSlow) {
			t.Error("a worker that stops looks like a time that is up")
		}
		return nil, tooSlow()
	})
	var ran atomic.Int32
	parent, child := asker("halts", &ran)
	eng := r.engineOn(be, engine.MaxReclaims(1), engine.GiveBackDelay(time.Millisecond))
	w := eng.Worker()
	if err := w.Register(parent, child); err != nil {
		t.Fatal(err)
	}
	stop := r.stoppable(w)
	h, err := parent.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, starting, "the start of the child")
	stop()
	r.worker(eng, defs(parent, child))
	if got, err := h.Result(r.ctx); err != nil || got.N != 7 {
		t.Fatalf("%+v, %v", got, err)
	}
}

// Children with big inputs start in parts of about a megabyte, so inputs that are too
// slow only together do not hold up the start. One with more than that is alone.
func TestBigInputsStartInSmallerParts(t *testing.T) {
	r, ns := newRig(t), &notices{}
	const kb = 1 << 10
	sizes := []int{300 * kb, 300 * kb, 300 * kb, 300 * kb, 2500 * kb, 300 * kb, 1, 1, 1000 * kb, 100 * kb}
	want := []int{3, 1, 1, 3, 1, 1}
	var mu sync.Mutex
	var parts []int
	be := startsKids(r, func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
		mu.Lock()
		parts = append(parts, len(runs))
		mu.Unlock()
		return r.be.Create(ctx, runs...)
	})
	child := workflow.Define("weighs", func(_ workflow.Ctx, s string) (int, error) { return len(s), nil })
	parent := workflow.Define("heavy", func(ctx workflow.Ctx, _ in) (int, error) {
		inputs := make([]string, len(sizes))
		for i, n := range sizes {
			inputs[i] = strings.Repeat("a", n)
		}
		g, err := workflow.Spawn(ctx, "kids", child, inputs, workflow.CountsOnly())
		if err != nil {
			return 0, err
		}
		all, err := workflow.Wait(ctx, "all", g.Done())
		return all.Succeeded, err
	})
	r.worker(r.engine(), defs(child))
	h := wayStart(r, ns, be, parent, in{})
	if got, err := h.Result(r.ctx); err != nil || got != len(sizes) {
		t.Fatalf("%d of %d children done, %v", got, len(sizes), err)
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(parts) != fmt.Sprint(want) {
		t.Errorf("the children started in parts of %v, want %v", parts, want)
	}
}
