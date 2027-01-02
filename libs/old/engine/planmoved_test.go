package engine_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// Somebody reset the run to its start after Bob had read it, and its new attempt has saved no call yet.
// Bob's plan for a call he saw says that the run moved on. A call that never was is not found.
func TestAPlanForACallThatIsGoneSaysTheRunMovedOn(t *testing.T) {
	r := newFakeRig(t)
	fl := workflow.Define("gone", func(ctx workflow.Ctx, _ in) (out, error) {
		return workflow.Run(ctx, "pay", func(context.Context) (out, error) {
			return out{}, workflow.Permanent(errors.New("the card was refused"))
		})
	})
	w := r.eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	stop := r.stoppable(w)
	h, err := fl.Start(r.ctx, r.eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	from := journal.ResetRequest{From: "pay#0"}
	if _, err := r.eng.PlanReset(r.ctx, h.Ref(), from); err != nil {
		t.Fatalf("setting: the plan for a call that is there: %v", err)
	}
	stop() // so the new attempt waits for a worker
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.eng.PlanReset(r.ctx, h.Ref(), from); !errors.Is(err, engine.ErrMovedOn) {
		t.Errorf("the plan for a call that is gone: %v, want ErrMovedOn", err)
	}
	if _, err := r.eng.PlanReset(r.ctx, h.Ref(), journal.ResetRequest{From: "never#0"}); !errors.Is(err, workflow.ErrNotFound) || errors.Is(err, engine.ErrMovedOn) {
		t.Errorf("the plan for a call that never was: %v, want ErrNotFound", err)
	}
}
