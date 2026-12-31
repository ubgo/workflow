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

// Payloads undo cannot open are refused while planning, before any undo.
func TestUndoRefusesPayloadsItCannotOpen(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	mail, charge := act{name: "mail", book: b}, act{name: "charge", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	mem := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(journal.WithCodec(mem, sealed{})), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, mem, "order-1", actions(t, mail, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "codec") {
		t.Fatalf("payloads under another codec: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v before refusing", b.list())
	}
	if res, err := undo.Run(ctx, journal.WithCodec(mem, sealed{}), "order-1", actions(t, mail, charge)); err != nil || len(res.Undone) != 2 {
		t.Fatalf("with the codec: %v %v", res, err)
	}
}

// A payload the undo cannot read (a changed type, a retired key) is refused
// before anything is undone, not halfway through.
func TestUndoOpensEveryPayloadBeforeUndoing(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	mail, charge := act{name: "mail", book: b}, act{name: "charge", book: b}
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
	num, ok := undo.Undoable[int, int](numAct{b})
	if !ok {
		t.Fatal("numAct has no undo")
	}
	res, err := undo.Run(ctx, store, "order-1", append(actions(t, mail), num))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "charge#0 (") || len(res.Undone) != 0 || len(b.list()) != 0 {
		t.Fatalf("a payload of another type: %v %v, book %v", res, err, b.list())
	}
}
