package undo_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// mayLook is a charge whose release of now may only look.
type mayLook struct {
	act
	looks *bool
}

func (a mayLook) ReadOnly() bool { return *a.looks }

// A charge with a key got no answer. The next try is that of a new release, whose action only
// looks, under the same key, and finds nothing to say. What it returned is no charge, and
// nobody knows of the one before: undo asks a person, and gives the look to no Undo.
func TestALookAfterAChargeThatGotNoAnswerIsNotUndone(t *testing.T) {
	for name, looks := range map[string]bool{"the same release": false, "one that only looks": true} {
		t.Run(name, func(t *testing.T) {
			ctx, store, b, now, tries := context.Background(), newStore(), &book{}, false, 0
			charge := mayLook{act{name: "charge", keyed: true, book: b, runs: &tries, fail: func(string) error {
				if tries == 1 {
					return errors.New("no answer")
				}
				return nil
			}}, &now}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				now = looks && tries == 1
				if _, err := workflow.Do(ctx, "charge", charge, in, workflow.Retry(workflow.RetryPolicy{Attempts: 2})); err != nil {
					return "", err
				}
				return "", errors.New("no courier")
			})
			if _, err := workflow.RunInline(ctx, fl, "10", workflow.Store(store), workflow.RunIDOf("o")); err == nil || tries != 2 {
				t.Fatalf("setting: the order charges in its second try and then fails: %v, %d tries", err, tries)
			}
			_, err := undo.Run(ctx, store, "o", actions(t, charge.act))
			if asks := errors.Is(err, undo.ErrNotCovered); asks != looks || len(b.list()) != 0 == looks {
				t.Errorf("undo asks a person: %v, want %v, and gave back %v: %v", asks, looks, b.list(), err)
			}
		})
	}
}
