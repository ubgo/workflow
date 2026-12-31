// Belongs to package directory: undo (package undo_test).

package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// Attempt 1 charges, and the courier fails. After a reset the provider refuses the same
// charge under the same key; the flow hears that an earlier attempt did it, and refunds.
// Undo must not give the money back once more.
func TestUndoSkipsWhatALaterAttemptGaveBack(t *testing.T) {
	ctx, b := context.Background(), &book{}
	charges, refunds := 0, 0
	charge := act{name: "charge", keyed: true, book: b, runs: &charges, fail: func(string) error {
		if charges == 2 {
			return workflow.Permanent(errors.New("declined"))
		}
		return nil
	}}
	refund := act{name: "refund", keyed: true, runs: &refunds}
	var heard error
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Do(ctx, "charge", charge, in)
		if err != nil {
			heard = err
			ref, ok := workflow.LastCall(ctx)
			if !ok {
				return "", errors.New("no last call")
			}
			if _, rerr := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in); rerr != nil {
				return "", errors.Join(err, rerr)
			}
			return "", err
		}
		return workflow.Run(ctx, "courier", func(context.Context) (string, error) { return "", errors.New("courier gone") }, workflow.ReadOnly())
	})
	store := newStore()
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("order-1"))...)
		return err
	}
	if err := run(); err == nil || charges != 1 || refunds != 0 {
		t.Fatalf("setting, attempt 1: %v, %d charges, %d refunds", err, charges, refunds)
	}
	if err := run(workflow.ResetFrom("charge#0")); err == nil || charges != 2 || refunds != 1 {
		t.Fatalf("setting, attempt 2: %v, %d charges, %d refunds", err, charges, refunds)
	}
	if heard == nil || !strings.Contains(heard.Error(), "an earlier attempt did it under the same key") {
		t.Fatalf("setting: the flow heard %v", heard)
	}
	plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge))
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(plan.Effects) != 0 {
		t.Errorf("the plan undoes %+v, and the flow gave the charge back itself", plan.Effects)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if err != nil {
		t.Fatalf("undo: %v", err)
	}
	if got := b.list(); len(got) != 0 || slices.ContainsFunc(res.Undone, func(k string) bool { return strings.Contains(k, "charge#0") }) {
		t.Errorf("given back a second time: %v (undone %v)", got, res.Undone)
	}
}

// Attempt 1 of the parcel charges, and the order fails later on. After a reset the
// parcel is refused before it comes to the charge. The order hears that the charge is not
// given back, and refunds. Undo must not give the money back once more: nobody can tell
// from the runs which work the refund was for, so it refuses.
func TestUndoAsksAPersonWhenAFailedChildLeftOlderWork(t *testing.T) {
	ctx, b := context.Background(), &book{}
	charge, refund := act{name: "charge", keyed: true, book: b}, act{name: "refund", keyed: true}
	sold := false
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Run(ctx, "stock", func(context.Context) (string, error) {
			if sold {
				return "", workflow.Permanent(errors.New("sold out"))
			}
			return "there", nil
		}, workflow.ReadOnly()); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "charge", charge, in)
	})
	var heard error
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "parcel", parcel, in); err != nil {
			heard = err
			paid, _ := workflow.LastCall(ctx)
			_, rerr := workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, in)
			return "", errors.Join(err, rerr)
		}
		return workflow.Run(ctx, "courier", func(context.Context) (string, error) { return "", errors.New("courier gone") }, workflow.ReadOnly())
	})
	store := newStore()
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("order-1"))...)
		return err
	}
	if err := run(); err == nil || heard != nil {
		t.Fatalf("setting, attempt 1: %v, the order heard %v", err, heard)
	}
	sold = true
	if err := run(workflow.ResetFrom("parcel#0")); err == nil || heard == nil || !strings.Contains(heard.Error(), "not given back: charge#0") {
		t.Fatalf("setting, attempt 2: %v, the order heard %v", err, heard)
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if got := b.list(); len(got) != 0 {
		t.Errorf("given back a second time: %v", got)
	}
	want := "parcel#0/a1/charge#0 (charge: refund#0 may have given it back, or not: look at the provider"
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), want) {
		t.Errorf("undo says %v, want a refusal that names the charge, the refund and what to do", err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip("parcel#0/a1/charge#0"))
	if err != nil || len(res.Undone) != 0 || len(b.list()) != 0 {
		t.Errorf("with the charge settled by hand: undone %v, %v, book %v; want nothing", res.Undone, err, b.list())
	}
}

// The parcel charges, its courier says no, and so does the refund it then tries. The order
// hears that the charge is not given back, and refunds it another way. Undo refuses, and
// does not give the money back once more.
func TestUndoAsksAPersonWhenAFailedChildCouldNotGiveBack(t *testing.T) {
	ctx, b := context.Background(), &book{}
	no := func(string) error { return workflow.Permanent(errors.New("no")) }
	charge, refund, byHand := act{name: "charge", keyed: true, book: b}, act{name: "refund", keyed: true, fail: no}, act{name: "transfer", keyed: true}
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		_, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, in)
		return "", err
	})
	var heard error
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, heard = workflow.Call(ctx, "parcel", parcel, in)
		paid, _ := workflow.LastCall(ctx)
		_, err := workflow.Do(workflow.Compensating(ctx, paid), "transfer", byHand, in)
		return "", errors.Join(heard, err)
	})
	store := newStore()
	_, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1"))
	if err == nil || heard == nil || !strings.Contains(heard.Error(), "not given back: charge#0") {
		t.Fatalf("setting: %v, the order heard %v", err, heard)
	}
	_, err = undo.Run(ctx, store, "order-1", actions(t, charge))
	if got := b.list(); len(got) != 0 {
		t.Errorf("given back a second time: %v", got)
	}
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "parcel#0/charge#0 (charge: parcel#0/refund#0 was refused, and transfer#0 may have given it back, or not") {
		t.Errorf("undo says %v, want a refusal that names the charge, its own refund and the transfer", err)
	}
}

// A child charged, tried to give the charge back and was refused, and ended done, which
// tells its caller nothing of the charge. What the caller gives back speaks for the charge
// when the caller heard no result: it no longer waited for the child, so it may have
// given back all that it found. Undo then asks a person. A caller that heard the result
// gave back what that told, so the charge stands.
func TestARefundAfterACallThatFailedMayBeOfAllBelowIt(t *testing.T) {
	for name, waited := range map[string]bool{"the caller heard the result": true, "the caller waited no longer": false} {
		t.Run(name, func(t *testing.T) {
			pay := ended("pay", did("pay", "charge", "done", 1), giveBack("pay", "charge", "no", 2))
			pay.Status = journal.RunDone
			order := ended("order")
			calls(&order, "pay", &pay, 1)
			if !waited {
				order.Records[0].Status, order.Records[0].Definite = journal.StatusFailed, false
			}
			order.Records = append(order.Records, giveBack("order", "pay", "done", 2))
			store := views{runs: map[journal.RunID]journal.View{"order": order, "pay": pay}}
			plan, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
			var nc *undo.NotCoveredError
			switch {
			case waited && (err != nil || len(plan.Effects) != 1):
				t.Errorf("the plan has %+v (%v), want the charge", plan.Effects, err)
			case !waited && (!errors.As(err, &nc) || !slices.Equal(nc.Keys, []string{"pay#0/charge#0"})):
				t.Errorf("the plan has %+v (%v), want a refusal that names the charge", plan.Effects, err)
			}
		})
	}
}
