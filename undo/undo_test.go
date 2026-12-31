package undo_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

func TestUndoNewestFirst(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"mail#0", "charge#0"}; !slices.Equal(res.Undone, want) {
		t.Fatalf("undone %v, want %v", res.Undone, want)
	}
	if want := []string{"mail:o1=mail(o1)", "charge:o1=charge(o1)"}; !slices.Equal(b.list(), want) {
		t.Fatalf("book %v, want %v", b.list(), want)
	}
	// The undo is a run: asked again, it returns its saved result and undoes
	// nothing twice.
	if res, err = undo.Run(ctx, store, "order-1", actions(t, charge, mail)); err != nil || len(res.Undone) != 2 {
		t.Fatalf("again: %v %v", res, err)
	}
	if len(b.list()) != 2 {
		t.Fatalf("undone twice: %v", b.list())
	}
}

func TestUndoRefusesWhatItCannotCover(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "mail#0") {
		t.Fatalf("missing undo: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("a refused undo undid %v", b.list())
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip("mail#0"))
	if err != nil || !slices.Equal(res.Undone, []string{"charge#0"}) {
		t.Fatalf("with Skip: %v %v", res, err)
	}
}

func TestUndoRefusesARehearsal(t *testing.T) {
	ctx := context.Background()
	store := newStore()
	v, err := store.View(ctx, "nothing")
	if !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("view of no run: %v %v", v, err)
	}
	if _, err := undo.Run(ctx, store, "nothing", nil); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("undo of no run: %v", err)
	}
	runs := dryRuns(t, store)
	if len(runs) != 1 {
		t.Fatalf("dry runs %v", runs)
	}
	if _, err := undo.Run(ctx, store, runs[0], nil); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "rehearsal") {
		t.Fatalf("undo of a rehearsal: %v", err)
	}
}

func TestUndoRefusesTwoActionsOfOneName(t *testing.T) {
	b := &book{}
	charge := act{name: "charge", book: b}
	_, err := undo.Run(context.Background(), newStore(), "order-1", actions(t, charge, charge))
	if !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("two actions named charge: %v", err)
	}
}

// A run that has not stopped may still make effects.
func TestUndoRefusesARunThatHasNotStopped(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", book: b}
	go_ := workflow.NewSignal[string]("go")
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "go", go_)
	}, workflow.Accepts(go_))
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("the order did not wait: %v", err)
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "waiting") {
		t.Fatalf("undo of a waiting run: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v", b.list())
	}
}

func ExampleRun() {
	fmt.Println(undo.FlowName)
	// Output: workflow.undo
}
