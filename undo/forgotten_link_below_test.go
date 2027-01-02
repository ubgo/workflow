package undo_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A child gives a charge back, and nobody hears what became of it. After a reset the order calls
// the same child again. That child is a compensation still, also when the code of the order has
// forgotten the link meanwhile: what it may have given back is made again as it was, and it does
// not send a refund under another key beside the first one.
func TestAChildIsHeldToItsRefundAfterTheLinkWasForgotten(t *testing.T) {
	for name, linkedAgain := range map[string]bool{"the link is there still": true, "the link is forgotten": false} {
		t.Run(name, func(t *testing.T) {
			ctx, store, linked, asks := context.Background(), newStore(), true, "refund"
			var sent []string
			charge := act{name: "charge", keyed: true, book: &book{}}
			bank := sendsKey{act{name: "bank", keyed: true, fail: func(in string) error {
				sent = append(sent, in)
				return errors.New("no answer")
			}}}
			once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
			back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) {
				return workflow.Do(ctx, "bank", bank, asks, once)
			}, once)
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				if linked {
					paid, _ := workflow.LastCall(ctx)
					ctx = workflow.Compensating(ctx, paid)
				}
				return workflow.Call(ctx, "back", back, in)
			}, once)
			play := func() error {
				_, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
				return err
			}
			kid := func() journal.View {
				t.Helper()
				v, err := store.View(ctx, "o")
				if err != nil || len(v.Children) != 1 {
					t.Fatalf("setting: %d children, %v", len(v.Children), err)
				}
				k, err := store.View(ctx, v.Children[0].Run)
				if err != nil {
					t.Fatal(err)
				}
				return k
			}
			if err := play(); err == nil || len(sent) != 1 || !kid().GivesBack() {
				t.Fatalf("setting: %v, sent %q, gives back: %v", err, sent, kid().GivesBack())
			}
			operatorReset(t, store, "o", journal.ResetRequest{From: "back#0"})
			linked, asks = linkedAgain, "refund it all"
			err := play()
			if k := kid(); err == nil || k.Attempt != 2 || !k.GivesBack() {
				t.Errorf("%v, attempt %d of the child gives something back: %v, want true", err, k.Attempt, k.GivesBack())
			}
			if len(sent) != 1 {
				t.Errorf("sent %q: the second is another refund, and the first may have paid", sent)
			}
		})
	}
}
