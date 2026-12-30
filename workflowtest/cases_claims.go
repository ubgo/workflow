package workflowtest

import (
	"context"
	"sync/atomic"

	"github.com/ubgo/workflow"
)

// holdClaimsCases: workflow.ClaimHolder (CapHoldClaims) stops one client
// taking work and cuts nothing it runs.
var holdClaimsCases = []testCase{
	{"HoldClaims: a running attempt finishes, nothing new starts, ResumeClaims takes the waiting work", func(e *env) {
		e.need(workflow.CapHoldClaims)
		h := as[workflow.ClaimHolder](e, "workflow.ClaimHolder")
		var first, second, other atomic.Int64
		var attempt atomic.Int64
		g := newGate(e.t)
		long := workflow.Workflow{Name: e.name("long"), Retry: *workflow.RetriesNone(), Steps: []workflow.Step{
			{Name: "first", Run: func(ctx context.Context, in []byte) ([]byte, error) {
				first.Add(1)
				info, _ := workflow.StepInfoFrom(ctx)
				attempt.Store(int64(info.Attempt))
				return in, g.wait(ctx)
			}},
			{Name: "second", After: []string{"first"}, Run: func(_ context.Context, in []byte) ([]byte, error) {
				second.Add(1)
				return in, nil
			}},
		}}
		short := oneStep(e.name("short"), func(_ context.Context, in []byte) ([]byte, error) {
			other.Add(1)
			return in, nil
		})
		e.up(long, short)
		if h.ClaimsHeld() {
			e.t.Fatal("a new client holds its claims")
		}
		running := e.enqueue(workflow.Job{Workflow: long.Name})
		e.eventually("the long step to start", 0, func() bool { return first.Load() == 1 })

		ctx, cancel := e.callCtx()
		defer cancel()
		for range 2 { // twice is the same as once
			if err := h.HoldClaims(ctx); err != nil {
				e.t.Fatalf("HoldClaims: %v", err)
			}
		}
		if !h.ClaimsHeld() {
			e.t.Fatal("ClaimsHeld is false after HoldClaims")
		}
		waiting := e.enqueue(workflow.Job{Workflow: short.Name}) // enqueueing goes on
		e.quiet()
		if n := other.Load(); n != 0 {
			e.t.Fatalf("a held client started %d new attempts", n)
		}
		g.open()
		e.quiet()
		e.quiet()
		if f, s, o := first.Load(), second.Load(), other.Load(); f != 1 || s != 0 || o != 0 {
			e.t.Fatalf("while held: first step ran %d times (want 1), next step %d (want 0), other run %d (want 0)", f, s, o)
		}
		if st := e.status(running); st.IsTerminal() {
			e.t.Fatalf("the run whose next step waits is %s", st)
		}

		for range 2 {
			if err := h.ResumeClaims(ctx); err != nil {
				e.t.Fatalf("ResumeClaims: %v", err)
			}
		}
		if h.ClaimsHeld() {
			e.t.Fatal("ClaimsHeld is true after ResumeClaims")
		}
		e.waitStatus(running, workflow.StatusSucceeded, 0)
		e.waitStatus(waiting, workflow.StatusSucceeded, 0)
		if f, a, s, o := first.Load(), attempt.Load(), second.Load(), other.Load(); f != 1 || a != 1 || s != 1 || o != 1 {
			e.t.Fatalf("first step ran %d times (attempt %d), next step %d, other run %d; want 1 each", f, a, s, o)
		}
	}},
	{"HoldClaims before Start starts held; a drain of a held client is clean", func(e *env) {
		e.need(workflow.CapHoldClaims)
		e.need(workflow.CapDrain)
		h := as[workflow.ClaimHolder](e, "workflow.ClaimHolder")
		ctx, cancel := e.callCtx()
		defer cancel()
		if err := h.HoldClaims(ctx); err != nil {
			e.t.Fatalf("HoldClaims before Start: %v", err)
		}
		var n atomic.Int64
		wf := oneStep(e.name("held"), func(_ context.Context, in []byte) ([]byte, error) {
			n.Add(1)
			return in, nil
		})
		e.up(wf)
		e.enqueue(workflow.Job{Workflow: wf.Name})
		e.quiet()
		if got := n.Load(); got != 0 {
			e.t.Fatalf("a client started held ran %d steps", got)
		}
		if err := as[workflow.Drainer](e, "workflow.Drainer").Drain(ctx); err != nil {
			e.t.Fatalf("Drain of a held client: %v", err)
		}
		if got := n.Load(); got != 0 {
			e.t.Fatalf("the drain ran %d steps", got)
		}
	}},
}
