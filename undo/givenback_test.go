package undo_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A flow charges, and gives half of it back when the customer cancels late. With the
// link the refund speaks for the whole charge, so Plan and Run undo nothing, but both
// say who gave it back. Without the link nothing is given back by the flow, and Run
// makes the Undo of both.
func TestARefundOfAPart(t *testing.T) {
	for name, c := range map[string]struct {
		linked bool
		skip   []string
		undone []string
		back   []undo.GivenBack
	}{
		"with the link":                        {linked: true, back: []undo.GivenBack{{Key: "charge#0", Action: "charge", By: "refund#0"}}},
		"with the link, the charge in Skip":    {linked: true, skip: []string{"charge#0"}},
		"without the link":                     {undone: []string{"refund#0", "charge#0"}},
		"without the link, the refund skipped": {skip: []string{"refund#0"}, undone: []string{"charge#0"}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, b := context.Background(), &book{}
			charge, refund := act{name: "charge", keyed: true, book: b}, act{name: "refund", keyed: true, book: b}
			fl := workflow.Define("booking", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				back := ctx
				if c.linked {
					made, _ := workflow.LastCall(ctx)
					back = workflow.Compensating(ctx, made)
				}
				return workflow.Do(back, "refund", refund, "half of "+in)
			})
			store := newStore()
			if _, err := workflow.RunInline(ctx, fl, "b1", workflow.Store(store), workflow.RunIDOf("booking-1")); err != nil {
				t.Fatal(err)
			}
			plan, err := undo.Plan(ctx, store, "booking-1", actions(t, charge, refund), undo.Skip(c.skip...))
			var planned []string
			for _, e := range plan.Effects {
				planned = append(planned, e.Key)
			}
			if err != nil || !slices.Equal(planned, c.undone) || !slices.Equal(plan.GivenBack, c.back) {
				t.Errorf("the plan undoes %v and has %+v given back (%v), want %v and %+v", planned, plan.GivenBack, err, c.undone, c.back)
			}
			res, err := undo.Run(ctx, store, "booking-1", actions(t, charge, refund), undo.Skip(c.skip...))
			if err != nil || !slices.Equal(res.Undone, c.undone) || !slices.Equal(res.GivenBack, c.back) {
				t.Errorf("it undid %v and has %+v given back (%v), want %v and %+v", res.Undone, res.GivenBack, err, c.undone, c.back)
			}
		})
	}
}

// One refund of a Call gives back all that its child did, and each thing is named: a
// charge, the work of a Run, and nothing for a read.
func TestTheWorkOfAChildThatWasGivenBackIsNamed(t *testing.T) {
	ctx := context.Background()
	charge, refund := act{name: "charge", keyed: true, book: &book{}}, act{name: "refund", keyed: true}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "look", readOnly{}, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Run(ctx, "ledger", func(context.Context) (string, error) { return "written", nil })
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no carrier"))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("setting: the run did not fail")
	}
	want := []undo.GivenBack{{Key: "pay#0/ledger#0", By: "refund#0"}, {Key: "pay#0/charge#0", Action: "charge", By: "refund#0"}}
	plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge))
	if err != nil || len(plan.Effects) != 0 || len(plan.Passed) != 0 || !slices.Equal(plan.GivenBack, want) {
		t.Errorf("the plan is %+v (%v), want %+v given back and nothing else", plan, err, want)
	}
}

// Two attempts that sent one key made one charge, so the list has it once, by the name
// of the newest. A generation that was pruned, and the body of a job, are named too.
func TestWhatWasGivenBackIsNamedOnce(t *testing.T) {
	for name, c := range map[string]struct {
		set  func(pay *journal.View)
		want undo.GivenBack
	}{
		"a charge made again under its key": {func(pay *journal.View) {
			pay.Past = []journal.Stretch{{Instance: "pay", Generation: 1, Attempt: 1, Called: true, Records: []journal.Record{did("pay", "charge", "done", 1)}}}
			again := did("pay", "charge", "done", 2)
			again.Attempt = 2
			pay.Attempt, pay.Records = 2, []journal.Record{again}
		}, undo.GivenBack{Key: "pay#0/charge#0", Action: "charge", By: "refund-pay#0"}},
		"a pruned generation": {func(pay *journal.View) {
			pay.Generation = 2
			pay.Past = []journal.Stretch{{Instance: "pay1", Generation: 1, Attempt: 1, Pruned: &journal.PrunedStretch{Stood: true}}}
		}, undo.GivenBack{Key: "pay#0/g1", By: "refund-pay#0"}},
		"the body of a job": {func(pay *journal.View) {
			pay.BodyKey, pay.BodyEnd = "b", journal.BodyDone
		}, undo.GivenBack{Key: "pay#0/~body", By: "refund-pay#0"}},
	} {
		t.Run(name, func(t *testing.T) {
			order, pay := ended("order"), ended("pay")
			c.set(&pay)
			calls(&order, "pay", &pay, 9)
			order.Records = append(order.Records, giveBack("order", "pay", "done", 10))
			store := views{runs: map[journal.RunID]journal.View{"order": order, "pay": pay}}
			plan, err := undo.Plan(context.Background(), store, "order", nil)
			if err != nil || len(plan.Effects) != 0 || !slices.Equal(plan.GivenBack, []undo.GivenBack{c.want}) {
				t.Errorf("the plan is %+v (%v), want %+v given back and nothing else", plan, err, c.want)
			}
		})
	}
}
