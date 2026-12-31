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

type oldReceipt struct {
	ID string `json:"id"`
}

type newReceipt struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents" workflow:"required"`
}

// oldPay is the action as it was when the run was made.
type oldPay struct{}

func (oldPay) Name() string                                 { return "pay" }
func (oldPay) Run(context.Context, int) (oldReceipt, error) { return oldReceipt{ID: "ch_1"}, nil }

// newPay is the action today: its result has an amount, and says that it is required.
type newPay struct{ undone *[]newReceipt }

func (newPay) Name() string { return "pay" }
func (newPay) Run(context.Context, int) (newReceipt, error) {
	return newReceipt{ID: "ch_2", Cents: 100}, nil
}
func (newPay) CanUndo() bool { return true }
func (p newPay) Undo(_ context.Context, _ int, r newReceipt) error {
	*p.undone = append(*p.undone, r)
	return nil
}

// A saved result that lacks a field marked as required is not undone: a refund of an
// amount nobody saved would be one of 0. It is named before anything is undone, under a
// codec too.
func TestUndoRefusesAResultWithoutARequiredField(t *testing.T) {
	for name, store := range map[string]journal.InlineStore{"plain": newStore(), "under a codec": journal.WithCodec(newStore(), sealed{})} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fl := workflow.Define("order", func(ctx workflow.Ctx, cents int) (string, error) {
				if _, err := workflow.Do(ctx, "charge", oldPay{}, cents); err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("out of stock"))
			})
			if _, err := workflow.RunInline(ctx, fl, 100, workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
				t.Fatal("setting: the order must fail")
			}
			var undone []newReceipt
			pay, ok := undo.Undoable(newPay{&undone})
			if !ok {
				t.Fatal("setting: no undo")
			}
			_, err := undo.Run(ctx, store, "order-1", []undo.Action{pay})
			if len(undone) != 0 {
				t.Errorf("undid %+v", undone)
			}
			if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "required field cents is missing") {
				t.Errorf("the error is %v", err)
			}
		})
	}
}
