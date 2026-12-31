package undo_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// The refund has its link in attempt 1, and the bank says a clear no. A reset sends it again on
// code that forgot the link, and now the money goes back. undo asks a person about such a refund
// when it is a Do. When a child makes it, undo must not give the charge back a second time unasked.
func TestAForgottenLinkAfterARefusedRefund(t *testing.T) {
	for name, asks := range map[string][]string{"a Do": {"back#0"}, "a Call": {"back#0/bank#0"}} {
		t.Run(name, func(t *testing.T) {
			ctx, store, linked, paidBack := context.Background(), newStore(), true, 0
			charge := act{name: "charge", keyed: true, book: &book{}}
			bank := sendsKey{act{name: "bank", keyed: true, fail: func(string) error {
				if linked {
					return workflow.Permanent(errors.New("not today"))
				}
				paidBack++
				return nil
			}}}
			back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "bank", bank, in) })
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				if linked {
					paid, _ := workflow.LastCall(ctx)
					ctx = workflow.Compensating(ctx, paid)
				}
				var err error
				if name == "a Do" {
					_, err = workflow.Do(ctx, "back", bank, in)
				} else {
					_, err = workflow.Call(ctx, "back", back, in)
				}
				if err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("no courier goes there"))
			})
			if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
				t.Fatal("setting: attempt 1 did not fail")
			}
			operatorReset(t, store, "o", journal.ResetRequest{From: "back#0"})
			linked = false
			_, failed := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
			v, err := store.View(ctx, "o")
			if failed == nil || err != nil || paidBack != 1 || len(v.Past) != 1 {
				t.Fatalf("setting: %v, %v, paid back %d times, %d older attempts", failed, err, paidBack, len(v.Past))
			}
			was, is := v.Past[0].Records[0], v.Records[len(v.Records)-1]
			for _, r := range v.Records {
				if r.Key == "back#0" {
					is = r
				}
			}
			if was.Key != "back#0" || was.Compensates != "charge#0" || !was.Declined() || is.Compensates != "" || is.Status != journal.StatusDone || was.Request != is.Request {
				t.Fatalf("setting: the refund was %+v and is %+v", was, is)
			}

			_, err = undo.Run(ctx, store, "o", actions(t, charge))
			if got := asksAbout(t, err); !slices.Equal(got, asks) {
				t.Errorf("asks about %v, want %v (the order says: %v)", got, asks, failed)
			}
			if got := charge.book.list(); len(got) > 0 {
				t.Errorf("the flow gave the charge back, and undo did it once more: %q", got)
			}
		})
	}
}
