package backendtest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var limitEngineCases = []testCase{
	{"limits/two-running-flows-swap-keys", limitsSwap},
	{"limits/a-parent-that-gives-way-blocks-no-child", limitsParent},
}

// swapIn says what a run of limitsSwap holds now and what it goes on with.
type swapIn struct{ Machine, Operator, NextMachine, NextOperator string }

// limitsSwap runs real flows on an engine: each of two runs holds two keys and
// waits, and then goes on under one of the other's, by ContinueAsNew or because
// an operator moved it to a version with other keys. Both end.
func limitsSwap(t *testing.T, h Harness) {
	for _, how := range []string{"ContinueAsNew", "Move"} {
		t.Run(how, func(t *testing.T) {
			f := newFixture(t, h)
			f.limiter()
			if how == "Move" {
				f.need(backend.CapMove)
			}
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			sig := workflow.NewSignal[string]("go")
			self := workflow.Ref[swapIn, int]("swap")
			body := func(c workflow.Ctx, v swapIn) (int, error) {
				if v.NextMachine == "" && how == "ContinueAsNew" {
					return 1, nil
				}
				if _, err := workflow.Wait(c, "w", sig); err != nil {
					return 0, err
				}
				if how == "Move" {
					return 1, nil
				}
				return 0, self.ContinueAsNew(c, swapIn{Machine: v.NextMachine, Operator: v.NextOperator})
			}
			v1 := workflow.Define("swap", body, workflow.Accepts(sig), workflow.Version(1)).
				LimitBy(1, func(v swapIn) string { return "machine:" + v.Machine }).
				LimitBy(1, func(v swapIn) string { return "operator:" + v.Operator })
			v2 := workflow.Define("swap", body, workflow.Accepts(sig), workflow.Version(2)).
				LimitBy(1, func(v swapIn) string { return "machine:" + v.NextMachine }).
				LimitBy(1, func(v swapIn) string { return "operator:" + v.NextOperator })
			eng := engine.New(f.be, engine.Poll(5*time.Millisecond), engine.Observe(f.observe))
			w := eng.Worker(engine.ManualVersions())
			f.noErr("register", w.Register(v1, v2))
			ended := make(chan struct{})
			go func() { defer close(ended); _ = w.Start(ctx) }()
			defer func() { cancel(); <-ended }()
			var refs []workflow.RunRef
			for _, in := range []swapIn{
				{Machine: "m1", Operator: "ann", NextMachine: "m1", NextOperator: "bob"},
				{Machine: "m2", Operator: "bob", NextMachine: "m1", NextOperator: "bob"},
			} {
				hd, err := v1.Start(ctx, eng, in)
				f.noErr("start", err)
				refs = append(refs, hd.Ref())
			}
			until := func(want workflow.RunStatus) { t.Helper(); f.reach(want, refs...) }
			until(journal.RunWaiting)
			if how == "Move" {
				for _, ref := range refs {
					f.noErr("move", eng.Move(ctx, ref, 2))
				}
			}
			for _, ref := range refs {
				f.noErr("send", workflow.Send(ctx, eng, ref, sig, "x"))
			}
			until(journal.RunDone)
		})
	}
}

// limitsParent: a parent under the account's limit waits for a child that needs
// the talk; the talk's holder wakes and needs the account. No refused run could
// open that circle: the parent holds the account "to the end of the run", and
// is not refused. With ReleaseWhileWaiting on the parent's limit all three end,
// which is the way out the guide gives (design 6.8).
func limitsParent(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	account, talk := func(int) string { return "account" }, func(int) string { return "talk" }
	sig := workflow.NewSignal[string]("go")
	child := workflow.Define("child", func(workflow.Ctx, int) (int, error) { return 1, nil }).LimitBy(1, talk)
	parent := workflow.Define("parent", func(c workflow.Ctx, _ int) (int, error) {
		return workflow.Call(c, "child", child, 1)
	}).LimitBy(1, account, workflow.ReleaseWhileWaiting())
	answer := workflow.Define("answer", func(c workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Wait(c, "w", sig)
		return 1, err
	}, workflow.Accepts(sig)).LimitBy(1, talk).LimitBy(1, account, workflow.ReleaseWhileWaiting())
	eng := engine.New(f.be, engine.Poll(5*time.Millisecond), engine.Observe(f.observe))
	w := eng.Worker()
	f.noErr("register", w.Register(child, parent, answer))
	ended := make(chan struct{})
	go func() { defer close(ended); _ = w.Start(ctx) }()
	defer func() { cancel(); <-ended }()
	q, err := answer.Start(ctx, eng, 1)
	f.noErr("start", err)
	f.reach(journal.RunWaiting, q.Ref())
	p, err := parent.Start(ctx, eng, 1)
	f.noErr("start", err)
	f.reach(journal.RunWaiting, p.Ref())
	f.noErr("send", workflow.Send(ctx, eng, q.Ref(), sig, "x"))
	f.reach(journal.RunDone, q.Ref(), p.Ref())
}
