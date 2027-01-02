package undo_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A sale has an order, and the order has a parcel. Each pays with its own card, and then
// the parcel fails, or a new release stops all three as changed. Bob reads what undo would
// give back, cancels the sale, as the package says, and undoes with the mark of his plan. The
// three charges are given back. When the sale was reset in between, they are not, also when
// it was cancelled right after that.
func TestACancelAfterThePlanKeepsItsMark(t *testing.T) {
	for name, c := range map[string]struct {
		changed, spawn, reset bool
	}{
		"the sale failed":                                   {},
		"the sale failed, over a Spawn":                     {spawn: true},
		"the sale stands changed":                           {changed: true},
		"the sale stands changed, over a Spawn":             {changed: true, spawn: true},
		"the sale failed, and was reset before the cancel":  {reset: true},
		"the sale changed, and was reset before the cancel": {changed: true, reset: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store, b, step := context.Background(), newStore(), &book{}, "label"
			charge := act{name: "charge", keyed: true, book: b}
			sent := workflow.NewSignal[string]("sent")
			below := func(ctx workflow.Ctx, id string, fl workflow.Flow[string, string], in string) (string, error) {
				if _, err := workflow.Do(ctx, "card", sendsKey{charge}, id+" "+in); err != nil {
					return "", err
				}
				if !c.spawn {
					return workflow.Call(ctx, id, fl, in)
				}
				g, err := workflow.Spawn(ctx, id, fl, []string{in}, workflow.ReportEach())
				if err != nil {
					return "", err
				}
				all, err := workflow.Wait(ctx, "all", g.Done())
				if err != nil {
					return "", err
				}
				if all.Succeeded != 1 {
					return "", workflow.Permanent(errors.New(id + " did not come"))
				}
				return "ok", nil
			}
			parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Run(ctx, step, func(context.Context) (string, error) { return "ok", nil }); err != nil {
					return "", err
				}
				if _, err := workflow.Do(ctx, "card", sendsKey{charge}, "parcel "+in); err != nil {
					return "", err
				}
				if !c.changed {
					return "", workflow.Permanent(errors.New("no driver"))
				}
				return workflow.Wait(ctx, "sent", sent)
			}, workflow.Accepts(sent))
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				return below(ctx, "parcel", parcel, in)
			})
			sale := workflow.Define("sale", func(ctx workflow.Ctx, in string) (string, error) {
				return below(ctx, "order", order, in)
			})
			run := func() error {
				_, err := workflow.RunInline(ctx, sale, "10", workflow.Store(store), workflow.RunIDOf("s"))
				return err
			}
			err := run()
			want := journal.RunFailed
			if c.changed {
				step, want = "sticker", journal.RunChanged // the new release
				err = run()
			}
			if v, readErr := store.View(ctx, "s"); readErr != nil || v.Status != want {
				t.Fatalf("setting: the sale is %s, want %s: %v, %v", v.Status, want, err, readErr)
			}
			plan, err := undo.Plan(ctx, store, "s", actions(t, charge))
			if err != nil || len(plan.Effects) != 3 {
				t.Fatalf("setting: the plan has %d effects, want 3: %v", len(plan.Effects), err)
			}
			if c.reset {
				operatorReset(t, store, "s", journal.ResetRequest{From: "order#0"})
			}
			if err := cancelRun(ctx, store, "s"); err != nil {
				t.Fatalf("setting: %v", err)
			}
			_, err = undo.Run(ctx, store, "s", actions(t, charge), undo.Seen(plan.Mark))
			if c.reset {
				if !errors.Is(err, journal.ErrPlanChanged) || len(b.list()) != 0 {
					t.Fatalf("after a reset undo gave back %v: %v", b.list(), err)
				}
				return
			}
			if err != nil || len(b.list()) != 3 {
				t.Fatalf("after the cancel undo gave back %v: %v", b.list(), err)
			}
		})
	}
}

// Undo names the action of what it cannot cover, where an action did it.
func TestNotCoveredNamesTheAction(t *testing.T) {
	ctx, store := context.Background(), newStore()
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "letter", act{name: "mail"}, in)
	})
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
		t.Fatal(err)
	}
	p, err := undo.Plan(ctx, store, "o", nil)
	if !errors.Is(err, undo.ErrNotCovered) || len(p.NotCovered) != 1 || p.NotCovered[0].Key != "letter#0" || p.NotCovered[0].Action != "mail" {
		t.Fatalf("not covered: %+v, %v", p.NotCovered, err)
	}
}
