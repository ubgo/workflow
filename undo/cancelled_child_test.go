package undo_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A sale calls an order, and the order a parcel, which waits. After a release the parcel stops
// as changed, and the two above with it. Undo gives the charge back. Then somebody cancels the
// parcel that is left over. The order must stay stopped: it would hand out the goods for money
// that is back, or give the money back once more by its own saga.
func TestACancelOfAChangedChildStartsNoUndoneRun(t *testing.T) {
	for name, c := range map[string]struct {
		pays   string // the run that charges
		undone string // the run that is undone
		saga   bool   // the order gives back what was charged, and has no other way
	}{
		"the order is undone and goes another way":   {pays: "order", undone: "order"},
		"the order is undone and has a saga":         {pays: "order", undone: "order", saga: true},
		"the parcel alone is undone":                 {pays: "parcel", undone: "parcel", saga: true},
		"the sale is undone, which alone had paid":   {pays: "sale", undone: "sale"},
		"the sale is undone, and the order had paid": {pays: "order", undone: "sale", saga: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store, b := context.Background(), newStore(), &book{}
			charges, pickups, refunds, step := 0, 0, 0, "label"
			charge := act{name: "charge", keyed: true, book: b, runs: &charges}
			pickup := act{name: "pickup", keyed: true, runs: &pickups}
			refund := act{name: "refund", keyed: true, runs: &refunds}
			sent := workflow.NewSignal[string]("sent")
			pay := func(ctx workflow.Ctx, who, in string) (workflow.CallRef, error) {
				if who != c.pays {
					return workflow.CallRef{}, nil
				}
				_, err := workflow.Do(ctx, "card", sendsKey{charge}, in)
				paid, _ := workflow.LastCall(ctx)
				return paid, err
			}
			parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Run(ctx, step, func(context.Context) (string, error) { return "ok", nil }); err != nil {
					return "", err
				}
				if _, err := pay(ctx, "parcel", in); err != nil {
					return "", err
				}
				return workflow.Wait(ctx, "sent", sent)
			}, workflow.Accepts(sent))
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				paid, err := pay(ctx, "order", in)
				if err != nil {
					return "", err
				}
				out, err := workflow.Call(ctx, "parcel", parcel, in)
				switch {
				case err == nil:
					return out, nil
				case !c.saga:
					return workflow.Do(ctx, "pickup", sendsKey{pickup}, in)
				case c.pays == "parcel":
					paid, _ = workflow.LastCall(ctx)
				}
				_, back := workflow.Do(workflow.Compensating(ctx, paid), "refund", sendsKey{refund}, in)
				return "", errors.Join(err, back)
			})
			sale := workflow.Define("sale", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := pay(ctx, "sale", in); err != nil {
					return "", err
				}
				return workflow.Call(ctx, "order", order, in)
			})
			run := func(more ...workflow.InlineOption) error {
				_, err := workflow.RunInline(ctx, sale, "10", append(more, workflow.Store(store), workflow.RunIDOf("s"))...)
				return err
			}
			view := func(id journal.RunID) journal.View {
				t.Helper()
				v, err := store.View(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				return v
			}
			if err := run(); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatalf("setting: the parcel waits: %v", err)
			}
			ids := map[string]journal.RunID{"sale": "s", "order": view("s").Children[0].Run}
			ids["parcel"] = view(ids["order"]).Children[0].Run
			step = "sticker" // the new release
			if err := run(); !errors.Is(err, workflow.ErrChanged) {
				t.Fatalf("setting: the sale stops as changed: %v", err)
			}
			for who, id := range ids {
				if s := view(id).Status; s != journal.RunChanged {
					t.Fatalf("setting: the %s is %s", who, s)
				}
			}
			if _, err := undo.Run(ctx, store, ids[c.undone], actions(t, charge)); err != nil || len(b.list()) != 1 {
				t.Fatalf("setting: the charge is given back: %v, %v", b.list(), err)
			}
			if err := cancelRun(ctx, store, ids["parcel"]); err != nil {
				t.Fatalf("setting: %v", err)
			}
			for _, who := range []string{"sale", "order"} {
				if s := view(ids[who]).Status; s != journal.RunChanged {
					t.Errorf("after a cancel of the parcel the %s is %s, though the charge was given back", who, s)
				}
			}
			wantRefused(t, "the sale again", run())
			if pickups != 0 || refunds != 0 {
				t.Errorf("the order went on: %d pickups, and %d refunds beside that of undo", pickups, refunds)
			}
			again := "order#0" // the way that the page names: make anew what was given back
			if c.pays == "sale" {
				again = "card#0"
			}
			if err := run(workflow.ResetFrom(again), workflow.NextKey(again)); !errors.Is(err, workflow.ErrWaiting) || charges != 2 {
				t.Errorf("a reset with a new key ended with %v after %d charges, want a second charge, and a new parcel that waits", err, charges)
			}
		})
	}
}
