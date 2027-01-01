package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// An effect its compensation undid is not undone again, and the compensation
// needs no undo of its own.
func TestUndoSkipsWhatACompensationUndid(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, hold := act{name: "charge", keyed: true, book: b}, act{name: "hold", keyed: true, book: b}
	refund := act{name: "refund", keyed: true}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "hold", hold, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		_, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in)
		return "", errors.Join(err, errors.New("carrier gone"))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge, hold))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(res.Undone, []string{"hold#0"}) {
		t.Fatalf("undone %v, want only hold#0", res.Undone)
	}
}

// A compensation that may or may not have run leaves its target untold.
func TestUndoRefusesAnUnknownCompensation(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	refund := act{name: "refund", keyed: true, fail: func(string) error { return errors.New("timed out") }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		_, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in)
		return "", errors.Join(err, errors.New("carrier gone"))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "charge#0") {
		t.Fatalf("an unknown compensation: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v after a refusal", b.list())
	}
}

// A child whose Call a done compensation undid in an old attempt is not
// undone again; what the order did after its reset is.
func TestUndoKeepsAChildsCompensationAcrossAttempts(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	failing := true
	charge := act{name: "charge", keyed: true, book: b}
	refund := act{name: "refund", keyed: true}
	ship := act{name: "ship", book: b, fail: func(string) error {
		if failing {
			return workflow.Permanent(errors.New("no carrier"))
		}
		return nil
	}}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		if _, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	failing = false
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1"), workflow.ResetFrom("ship#0")); err != nil {
		t.Fatal(err)
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge, ship)); err != nil {
		t.Fatal(err)
	}
	// The refund of the first attempt still covers the child's charge: only
	// what was shipped after the reset is undone.
	if got := b.list(); len(got) != 1 || !strings.HasPrefix(got[0], "ship:") {
		t.Fatalf("undid %v: want the shipment only", got)
	}
}

// An undo of the refund's child alone takes the refund back, so the charge stands again. An
// undo of the order then says so, and not that the charge was given back.
func TestARefundThatWasUndoneIsNoRefund(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, refund := act{name: "charge", keyed: true, book: b}, act{name: "refund", keyed: true, book: b}
	back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "refund", refund, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		_, err := workflow.Call(workflow.Compensating(ctx, ref), "back", back, in)
		return "", errors.Join(err, errors.New("carrier gone"))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	v, err := store.View(ctx, "order-1")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("setting: the order has the children %v (%v), want one", v.Children, err)
	}
	if _, err := undo.Run(ctx, store, v.Children[0].Run, actions(t, refund)); err != nil || len(b.list()) != 1 {
		t.Fatalf("setting: the undo of the refund: %v, book %v", err, b.list())
	}
	for range 2 { // asking again changes nothing
		res, err := undo.Run(ctx, store, "order-1", actions(t, charge, refund))
		if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "back#0 may have given it back, or not") || len(res.Undone) != 0 {
			t.Fatalf("undone %v (%v): want a refusal that names the refund", res, err)
		}
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip("charge#0")); err != nil || len(b.list()) != 1 {
		t.Fatalf("with the charge dealt with by hand: %v, book %v", err, b.list())
	}
}

// A child a compensating Call started is the compensation itself: undo never
// reverses it (that would charge the customer again).
func TestUndoLeavesACompensatingChildAlone(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, refund := act{name: "charge", keyed: true, book: b}, act{name: "refund", keyed: true, book: b}
	back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "refund", refund, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		_, err := workflow.Call(workflow.Compensating(ctx, ref), "back", back, in)
		return "", errors.Join(err, errors.New("carrier gone"))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge, refund))
	if err != nil || len(res.Undone) != 0 || len(b.list()) != 0 {
		t.Fatalf("undone %v (%v), book %v: want nothing", res, err, b.list())
	}
}

// A Call whose compensation may or may not have run leaves its child untold.
func TestUndoRefusesAChildAnUnknownCompensationReached(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	refund := act{name: "refund", keyed: true, fail: func(string) error { return errors.New("timed out") }}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		_, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in)
		return "", errors.Join(err, errors.New("carrier gone"))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "pay#0") {
		t.Fatalf("a child behind an unknown compensation: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v after a refusal", b.list())
	}
}
