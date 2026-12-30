package backendtest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/a-woken-run-meets-one-that-wants-its-key", limitsWoken)
	register("limits/two-running-flows-swap-keys", limitsSwap)
}

// limitsWoken: a sleeping run holds one key and gave back the other; the run
// that took it asks for the first and waits. The sleeper wakes and asks for its
// second key: that is where the circle would close (design 6.8).
func limitsWoken(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	kept, lent := journal.LimitKey{Key: "kept", Max: 1}, journal.LimitKey{Key: "lent", Max: 1}
	lent.ReleaseWhileWaiting = true
	sleeper := f.holds("sleeper", kept, lent)
	lent.ReleaseWhileWaiting = false
	taker := f.holds("taker", lent)
	if f.admit(f.claimOne("taker", taker), nil, lent, kept) {
		t.Fatal("a run was admitted under a key a sleeping run holds")
	}
	for round, ended := 0, 0; ended < 2; round++ {
		if round == 10 {
			t.Fatalf("%d of 2 runs ended, the others wait for each other: %s, %s", ended, f.get(sleeper).Status, f.get(taker).Status)
		}
		for _, flow := range []string{"sleeper", "taker"} {
			for _, c := range f.claim("n1", 1, flow) {
				if f.admit(c, nil, kept, lent) {
					f.done(c)
					ended++
				}
			}
		}
	}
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
				f.need(engine.CapMove)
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
			eng := engine.New(f.be, engine.Poll(5*time.Millisecond))
			w := eng.Worker(engine.ManualVersions())
			f.no("register", w.Register(v1, v2))
			ended := make(chan struct{})
			go func() { defer close(ended); _ = w.Start(ctx) }()
			defer func() { cancel(); <-ended }()
			var refs []workflow.RunRef
			for _, in := range []swapIn{
				{Machine: "m1", Operator: "ann", NextMachine: "m1", NextOperator: "bob"},
				{Machine: "m2", Operator: "bob", NextMachine: "m1", NextOperator: "bob"},
			} {
				hd, err := v1.Start(ctx, eng, in)
				f.no("start", err)
				refs = append(refs, hd.Ref())
			}
			limit := 10 * time.Second
			if f.real {
				limit = time.Minute
			}
			until := func(want workflow.RunStatus) {
				t.Helper()
				for _, ref := range refs {
					poll(t, limit, "a run is "+string(want)+" (the two wait for each other)", func() bool {
						row, err := f.be.Get(ctx, ref)
						f.no("get", err)
						return row.Status == want
					})
				}
			}
			until(journal.RunWaiting)
			if how == "Move" {
				for _, ref := range refs {
					f.no("move", eng.Move(ctx, ref, 2))
				}
			}
			for _, ref := range refs {
				f.no("send", workflow.Send(ctx, eng, ref, sig, "x"))
			}
			until(journal.RunDone)
		})
	}
}
