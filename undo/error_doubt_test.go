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

// The error of a failed run lists what was "not given back". A refund went out for the charge,
// and nobody knows whether it worked, or what it was for. undo.Plan and journal.Standings say so.
// The list has to say it too, or who reads it gives the money back by hand once more.
func TestTheErrorSaysOfAChargeThatItMayBeBack(t *testing.T) {
	no := workflow.Permanent(errors.New("the bank is closed"))
	charge := act{name: "charge", keyed: true, book: &book{}}
	// pay charges and makes a refund of it, which ends with err.
	pay := func(ctx workflow.Ctx, in string, err error) error {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return err
		}
		paid, _ := workflow.LastCall(ctx)
		_, err = workflow.Do(workflow.Compensating(ctx, paid), "refund", act{name: "refund", keyed: true, fail: func(string) error { return err }}, in)
		return err
	}
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) { return "", pay(ctx, in, no) })
	for name, c := range map[string]struct {
		body func(ctx workflow.Ctx, in string) error // what the order does before it gives up
		path string
	}{
		"its own refund got no answer": {func(ctx workflow.Ctx, in string) error {
			if err := pay(ctx, in, errors.New("no reply")); err == nil {
				return errors.New("setting: the refund got an answer")
			}
			return nil
		}, "charge#0"},
		"the child's refund was refused, and the order's is done": {func(ctx workflow.Ctx, in string) error {
			if _, err := workflow.Call(ctx, "parcel", parcel, in); err == nil {
				return errors.New("setting: the child did not fail")
			}
			paid, _ := workflow.LastCall(ctx)
			_, err := workflow.Do(workflow.Compensating(ctx, paid), "transfer", act{name: "transfer", keyed: true}, in)
			return err
		}, "parcel#0/charge#0"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store := context.Background(), newStore()
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if err := c.body(ctx, in); err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("no courier goes there"))
			})
			_, failed := workflow.RunInline(ctx, order, "10", workflow.Store(store), workflow.RunIDOf("o"))
			if failed == nil || !strings.Contains(failed.Error(), "no courier") {
				t.Fatalf("setting: the order ended with %v", failed)
			}
			_, err := undo.Plan(ctx, store, "o", actions(t, charge))
			if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "may have given it back") {
				t.Fatalf("setting: undo is not in doubt about the charge: %v", err)
			}
			word := journal.Undone("none")
			read := func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }
			if err := journal.Standings(read, "o", func(s journal.Standing) error {
				if s.Record.Key == "charge#0" {
					word = s.Word
				}
				return nil
			}); err != nil || word != journal.UndoneUnknown {
				t.Fatalf("setting: Standings says %q of the charge, %v", word, err)
			}
			v, err := store.View(ctx, "o")
			if err != nil || v.Err == nil {
				t.Fatalf("setting: %+v, %v", v.Err, err)
			}
			_, left, found := strings.Cut(v.Err.Msg, "; not given back: ")
			if !found || !strings.HasPrefix(left, c.path) {
				t.Fatalf("setting: the error does not list the charge: %q", v.Err.Msg)
			}
			if !strings.Contains(left, "may have been given back") {
				t.Errorf("the error says flatly that %q was not given back, and undo says that it may be back:\n%s", left, v.Err.Msg)
			}
		})
	}
}
