package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A child that fails is resumed by the operator before its parent took the
// end: the child finishes and the parent continues with its result.
func TestChildResume(t *testing.T) {
	r := newRig(t)
	var broken atomic.Bool
	broken.Store(true)
	gate := make(chan struct{})
	// the body has a bug (fixed by the flag) after a saved call: a resume
	// runs the body again over that call.
	child := workflow.Define("cr-child", func(ctx workflow.Ctx, v in) (out, error) {
		o, err := workflow.Run(ctx, "work", func(context.Context) (out, error) { return out{N: 7}, nil })
		if err == nil && broken.Load() {
			hold(t, gate)
			return out{}, workflow.Permanent(errors.New("a bug in the body"))
		}
		return o, err
	})
	parent := workflow.Define("cr-parent", func(ctx workflow.Ctx, v in) (out, error) {
		o, err := workflow.Call(ctx, "child", child, v)
		return out{N: o.N * 2}, err
	})
	r.worker(r.eng, defs(parent, child))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent to wait on its child", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	if err := r.eng.Pause(r.ctx, backend.PauseTarget{Flow: "cr-parent"}); err != nil {
		t.Fatal(err)
	}
	close(gate)
	var kid workflow.RunRef
	r.eventually("the child to fail", func() bool {
		p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "cr-child"})
		if err != nil || len(p.Runs) == 0 {
			return false
		}
		kid = workflow.RunRef{ID: p.Runs[0].ID}
		return p.Runs[0].Status == journal.RunFailed
	})
	broken.Store(false)
	if err := r.eng.Resume(r.ctx, kid); err != nil {
		t.Fatal(err)
	}
	r.eventually("the child done", func() bool { return r.status(kid) == journal.RunDone })
	if err := r.eng.Unpause(r.ctx, backend.PauseTarget{Flow: "cr-parent"}); err != nil {
		t.Fatal(err)
	}
	o, err := h.Result(r.ctx)
	if err != nil || o.N != 14 {
		t.Fatalf("parent: %v %v, want 14", o, err)
	}
	if err := r.eng.Resume(r.ctx, kid); err == nil {
		t.Fatal("a done child was resumed")
	}
}

// A failed child taken by its parent is recovered by a reset of the parent,
// which starts the same child again from its start.
func TestChildRecoveredByParentReset(t *testing.T) {
	r := newRig(t)
	var broken atomic.Bool
	broken.Store(true)
	var starts atomic.Int32
	child := workflow.Define("rr-child", func(ctx workflow.Ctx, v in) (out, error) {
		starts.Add(1)
		return workflow.Run(ctx, "work", func(context.Context) (out, error) {
			if broken.Load() {
				return out{}, errors.New("upstream down")
			}
			return out{N: 3}, nil
		})
	})
	parent := workflow.Define("rr-parent", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Call(ctx, "child", child, v)
	})
	r.worker(r.eng, defs(parent, child))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err == nil {
		t.Fatal("the parent ended done with a failed child")
	}
	broken.Store(false)
	plan, err := r.eng.PlanReset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart})
	if err != nil {
		t.Fatalf("plan: %v (%+v)", err, plan)
	}
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); err != nil {
		t.Fatal(err)
	}
	o, err := h.Result(r.ctx)
	if err != nil || o.N != 3 {
		t.Fatalf("parent after reset: %v %v", o, err)
	}
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "rr-child"})
	if err != nil || len(p.Runs) != 1 {
		t.Fatalf("children: %d %v, want the same child started again", len(p.Runs), err)
	}
}

// Cancelling a parent that waits on a Call child cancels the child too.
func TestCancelCascade(t *testing.T) {
	r := newRig(t)
	approve := workflow.NewSignal[string]("approve")
	child := workflow.Define("cc-child", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "approval", approve)
		return out{}, err
	}, workflow.Accepts(approve))
	parent := workflow.Define("cc-parent", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Call(ctx, "child", child, v)
	})
	r.worker(r.eng, defs(parent, child))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	var kid workflow.RunRef
	r.eventually("the child to wait", func() bool {
		p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "cc-child"})
		if err != nil || len(p.Runs) == 0 {
			return false
		}
		kid = workflow.RunRef{ID: p.Runs[0].ID}
		return p.Runs[0].Status == journal.RunWaiting && r.status(h.Ref()) == journal.RunWaiting
	})
	if err := h.Cancel(r.ctx); err != nil {
		t.Fatal(err)
	}
	r.eventually("both cancelled", func() bool {
		return r.status(h.Ref()) == journal.RunCancelled && r.status(kid) == journal.RunCancelled
	})
}

// A Call with a Timeout gives up on a child that does not end in time: the
// parent gets ErrTimeout and the child is asked to cancel.
func TestCallTimeout(t *testing.T) {
	r := newRig(t)
	approve := workflow.NewSignal[string]("approve")
	child := workflow.Define("ct-child", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "approval", approve)
		return out{}, err
	}, workflow.Accepts(approve))
	parent := workflow.Define("ct-parent", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Call(ctx, "child", child, v, workflow.Timeout(200*time.Millisecond))
		if !errors.Is(err, workflow.ErrTimeout) {
			return out{}, err
		}
		_, err = workflow.Wait(ctx, "after", approve)
		return out{N: -1}, err
	}, workflow.Accepts(approve))
	r.worker(r.eng, defs(parent, child))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent waits after the timeout", func() bool { return r.status(h.Ref()) == journal.RunWaiting && r.childCount("ct-child") == 1 })
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "ct-child"})
	if err != nil {
		t.Fatal(err)
	}
	// the timeout itself stops the child, not the parent's end
	r.eventually("the child cancelled", func() bool { return r.status(workflow.RunRef{ID: p.Runs[0].ID}) == journal.RunCancelled })
	if s := r.status(h.Ref()); s.Stopped() {
		t.Fatalf("parent %v, want it still live", s)
	}
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), approve, "go"); err != nil {
		t.Fatal(err)
	}
	o, err := h.Result(r.ctx)
	if err != nil || o.N != -1 {
		t.Fatalf("parent: %v %v, want the timeout branch", o, err)
	}
}

// childCount is the number of runs of flow.
func (r *rig) childCount(flow string) int {
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: flow})
	if err != nil {
		r.t.Fatal(err)
	}
	return len(p.Runs)
}
