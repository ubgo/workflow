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

// The order gives its payment back, and nobody knows whether the refund worked. Undo sends a
// person to the provider. It names the refund when the payment is one Do. It has to name it too
// when the payment is a child that charges in its body, or a call that went out with a key and
// without: that person gives the money back once more.
func TestUndoNamesTheRefundInDoubtOfEveryThingItAsksAbout(t *testing.T) {
	const one, body, half = "a call", "the body of a child", "a call with a key and then without"
	for _, paidBy := range []string{one, body, half} {
		t.Run(paidBy, func(t *testing.T) {
			ctx, store, isKeyed, attempts := context.Background(), newStore(), true, 1
			if paidBy == half {
				attempts = 2
			}
			charge := act{name: "charge", book: &book{}, keyedBy: &isKeyed}
			job := workflow.Define("job", func(workflow.Ctx, string) (string, error) { return "charged", nil })
			attempt := 1
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				var err error
				if paidBy == body {
					_, err = workflow.Call(ctx, "charge", job, in)
				} else {
					_, err = workflow.Do(ctx, "charge", sendsKey{charge}, in)
				}
				if err != nil {
					return "", err
				}
				if paid, _ := workflow.LastCall(ctx); attempt == attempts {
					_, _ = workflow.Do(workflow.Compensating(ctx, paid), "refund", act{name: "refund", keyed: true, fail: func(string) error { return errors.New("no reply") }}, in)
				}
				return "", workflow.Permanent(errors.New("no courier"))
			})
			for ; attempt <= attempts; attempt++ {
				opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
				if attempt == 2 {
					isKeyed = false
					opts = append(opts, workflow.ResetFrom("charge#0"))
				}
				if _, err := workflow.RunInline(ctx, fl, "10", opts...); err == nil || !strings.Contains(err.Error(), "no courier") {
					t.Fatalf("setting: attempt %d ended with %v", attempt, err)
				}
			}
			isInDoubt := false
			read := func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }
			if err := journal.Standings(read, "o", func(s journal.Standing) error {
				isInDoubt = isInDoubt || s.Word == journal.UndoneUnknown && s.By == "refund#0"
				return nil
			}); err != nil || !isInDoubt {
				t.Fatalf("setting: Standings does not say that refund#0 may have given it back: %v", err)
			}
			_, err := undo.Plan(ctx, store, "o", actions(t, charge))
			if !errors.Is(err, undo.ErrNotCovered) {
				t.Fatalf("setting: undo asks nobody: %v", err)
			}
			if !strings.Contains(err.Error(), "refund#0 may have given it back") {
				t.Errorf("undo sends a person to the provider and hides refund#0: %v", err)
			}
		})
	}
}
