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

// A target a reset moved while it was undone is not undone further: the
// plan no longer matches its effects.
func TestUndoStopsWhenTheTargetMoves(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	store := newStore()
	mail := act{name: "mail", book: b, undoFail: func() error {
		operatorReset(t, store, "order-1", journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0", "mail#0"}})
		return nil
	}}
	charge := act{name: "charge", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, mail, charge))
	if !errors.Is(err, undo.ErrNotStopped) || !slices.Equal(res.Undone, []string{"mail#0"}) || !slices.Equal(b.list(), []string{"mail:o1=mail(o1)"}) {
		t.Fatalf("a target reset mid-undo: %v %v, book %v", res, err, b.list())
	}
}

// resumedOrder fails after charge and mail, and also ships once resumed on
// changed code. Undoing the effect named by at resumes it.
func resumedOrder(t *testing.T, at string) (testStore, []undo.Action, *book) {
	t.Helper()
	ctx := context.Background()
	b := &book{}
	store := newStore()
	changed := false
	var fl workflow.Flow[string, string]
	resume := func() error {
		changed = true
		if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
			t.Error("the resumed run did not fail")
		}
		return nil
	}
	ship := act{name: "ship", book: b}
	mail, charge := act{name: "mail", book: b}, act{name: "charge", book: b}
	if at == "mail" {
		mail.undoFail = resume
	} else {
		charge.undoFail = resume
	}
	fl = workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, in); err != nil {
			return "", err
		}
		if changed {
			if _, err := workflow.Do(ctx, "ship", ship, in); err != nil {
				return "", err
			}
		}
		return "", workflow.Permanent(errors.New("carrier gone"))
	})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the run did not fail")
	}
	return store, actions(t, mail, charge, ship), b
}

// A resume that ends failed again, at the same generation and attempt, still
// moved the target: undo stops rather than report a rollback that misses
// what the resume did.
func TestUndoStopsWhenAResumeAddsAnEffect(t *testing.T) {
	ctx := context.Background()
	store, as, _ := resumedOrder(t, "mail")
	res, err := undo.Run(ctx, noMark{store}, "order-1", as)
	if !errors.Is(err, workflow.ErrMisuse) || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("a resume between two effects: %v %v", res, err)
	}
	// After the last effect too.
	store, as, b := resumedOrder(t, "charge")
	res, err = undo.Run(ctx, noMark{store}, "order-1", as)
	if !errors.Is(err, workflow.ErrMisuse) || !slices.Equal(res.Undone, []string{"mail#0", "charge#0"}) {
		t.Fatalf("a resume during the last effect: %v %v", res, err)
	}
	if res, err := undo.Run(ctx, noMark{store}, "order-1", as); err != nil || len(res.Undone) != 3 || !slices.Equal(b.list(), []string{"mail:o1=mail(o1)", "charge:o1=charge(o1)", "ship:o1=ship(o1)"}) {
		t.Fatalf("called again: %v %v, book %v: want each undone once", res, err, b.list())
	}
}

// A child that moves while its parent is undone stops the undo too.
func TestUndoStopsWhenAChildMoves(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	moved := false
	charge := act{name: "charge", keyed: true, book: b}
	mail := act{name: "mail", book: b, undoFail: func() error { moved = true; return nil }}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	v, err := store.View(ctx, "order-1")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("children %v %v", v.Children, err)
	}
	child := v.Children[0].Run
	res, err := undo.Run(ctx, movingChild{store, child, &moved}, "order-1", actions(t, mail, charge))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), string(child)) || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("a child moved mid-undo: %v %v", res, err)
	}
}

// A plain job that ran again since the plan stops the undo, though its status
// and attempt are the same and it has no records to tell.
func TestPlainJobRanAgain(t *testing.T) {
	store := newStore()
	places()["the target"].run(t, store, act{})
	var reads int
	if _, err := undo.Run(context.Background(), rerun{store, "r", &reads}, "r", nil, undo.Skip("~body")); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("got %v, want a refusal: the run moved", err)
	}
}
