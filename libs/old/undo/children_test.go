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

// Undo reaches into the child runs a Call started, at the Call's place.
func TestUndoCoversChildren(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, label, mail := act{name: "charge", keyed: true, book: b}, act{name: "label", keyed: true, book: b}, act{name: "mail", book: b}
	pay := workflow.Define("payment", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "label", label, in)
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
	_, err := undo.Run(ctx, store, "order-1", actions(t, mail, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "pay#0/label#0") {
		t.Fatalf("child effect with no undo: %v", err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, mail, charge, label))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"mail#0", "pay#0/label#0", "pay#0/charge#0"}; !slices.Equal(res.Undone, want) {
		t.Fatalf("undone %v, want %v", res.Undone, want)
	}
}

func TestUndoRefusesAChildThatHasNotStopped(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Call(ctx, "pay", pay, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	v, err := store.View(ctx, "order-1")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("children %v %v", v.Children, err)
	}
	_, err = undo.Run(ctx, waitingChild{store, v.Children[0].Run}, "order-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotStopped) || !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "pay#0") || !strings.Contains(err.Error(), "waiting") {
		t.Fatalf("a waiting child: %v", err)
	}
	if _, err = undo.Run(ctx, waitingChild{store, v.Children[0].Run}, "order-1", actions(t, charge), undo.Skip("pay#0", "pay#0/charge#0")); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("a Skip passed over a waiting child: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v", b.list())
	}
}
