package undo_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// The order charges, and the courier says no. The order gives the charge back with a
// Compensating Call to a flow that first looks whether the money is back already, as a
// person at the bank may have seen to it. Whichever way that flow ends done, the charge is
// given back: the order's error must not call it standing, undo must not give it back once
// more, and no reset may go back over it.
func TestAGiveBackThatFoundItDoneCounts(t *testing.T) {
	for name, back := range map[string]bool{"the flow refunds": false, "the flow finds the money back": true} {
		t.Run(name, func(t *testing.T) {
			ctx, b := context.Background(), &book{}
			charges, refunds := 0, 0
			charge := act{name: "charge", keyed: true, book: b, runs: &charges}
			refund := act{name: "refund", keyed: true, runs: &refunds}
			giveBack := workflow.Define("give-back", func(ctx workflow.Ctx, in string) (string, error) {
				there, err := workflow.Run(ctx, "look", func(context.Context) (bool, error) { return back, nil }, workflow.ReadOnly())
				if err != nil || there {
					return "back already", err
				}
				return workflow.Do(ctx, "refund", refund, in)
			})
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				paid, ok := workflow.LastCall(ctx)
				if !ok {
					return "", errors.New("no last call")
				}
				_, err := workflow.Run(ctx, "courier", func(context.Context) (string, error) {
					return "", workflow.Permanent(errors.New("no driver"))
				}, workflow.ReadOnly())
				if err == nil {
					return "", errors.New("the courier came")
				}
				_, rerr := workflow.Call(workflow.Compensating(ctx, paid), "give-back", giveBack, in)
				return "", errors.Join(err, rerr)
			})
			store := newStore()
			run := func(more ...workflow.InlineOption) error {
				_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("order-1"))...)
				return err
			}
			failed := run()
			wantRefunds := 1
			if back {
				wantRefunds = 0
			}
			v, err := store.View(ctx, "order-1")
			if err != nil || failed == nil || charges != 1 || refunds != wantRefunds {
				t.Fatalf("setting: %v, %v, %d charges, %d refunds, want 1 and %d", failed, err, charges, refunds, wantRefunds)
			}
			linked := false
			for _, r := range v.Records {
				linked = linked || r.Kind == journal.KindCall && r.Status == journal.StatusDone && r.Compensates == "charge#0"
			}
			if !linked {
				t.Fatalf("setting: no done Call that gives charge#0 back in %+v", v.Records)
			}

			if strings.Contains(failed.Error(), "may still stand: ") || !workflow.IsPermanent(failed) {
				t.Errorf("the order's error is %q, permanent %v: the charge is given back, so nothing of it stands", failed, workflow.IsPermanent(failed))
			}
			plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge))
			if err != nil || len(plan.Effects) != 0 {
				t.Errorf("the plan would undo %+v (%v), and the flow gave the charge back", plan.Effects, err)
			}
			var forward *journal.ForwardError
			if err := run(workflow.ResetFrom("courier#0")); !errors.As(err, &forward) {
				t.Errorf("a reset that forgets the give-back: %v, want a *journal.ForwardError", err)
			}
			if charges != 1 {
				t.Errorf("%d charges", charges)
			}
			if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(b.list()) != 0 {
				t.Errorf("undo gave back a second time: %v (%v)", b.list(), err)
			}
		})
	}
}

// A look is no give-back, though it is made on the Ctx of one: the flow reads whether the
// charge can be given back, the refund is then refused, and the charge still stands.
func TestALookBeforeARefusedRefundGivesNothingBack(t *testing.T) {
	looks := map[string]func(ctx workflow.Ctx) error{
		"a Run that only reads": func(ctx workflow.Ctx) error {
			_, err := workflow.Run(ctx, "look", func(context.Context) (bool, error) { return true, nil }, workflow.ReadOnly())
			return err
		},
		"a Do that only reads":       func(ctx workflow.Ctx) error { _, err := workflow.Do(ctx, "look", readOnly{}, "x"); return err },
		"a Do that has no effect":    func(ctx workflow.Ctx) error { _, err := workflow.Do(ctx, "look", noEffect{}, "x"); return err },
		"nothing before the refusal": func(workflow.Ctx) error { return nil },
	}
	for name, look := range looks {
		t.Run(name, func(t *testing.T) {
			ctx, b := context.Background(), &book{}
			charge := act{name: "charge", keyed: true, book: b}
			refund := act{name: "refund", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("too late")) }}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				paid, _ := workflow.LastCall(ctx)
				if err := look(workflow.Compensating(ctx, paid)); err != nil {
					return "", err
				}
				return workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, in)
			})
			store := newStore()
			_, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1"))
			if err == nil || !strings.Contains(err.Error(), "may still stand: ") || workflow.IsPermanent(err) {
				t.Errorf("the order's error is %v, and the charge stands", err)
			}
			if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(b.list()) != 1 {
				t.Errorf("undo gave back %v (%v), want the one charge", b.list(), err)
			}
		})
	}
}
