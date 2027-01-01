package agree_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// refund is a refund that ends with err.
type refund struct{ err error }

func (refund) Name() string { return "refund" }
func (refund) Keyed() bool  { return true }
func (r refund) Run(ctx context.Context, _ string) (string, error) {
	_, _ = workflow.CallKey(ctx)
	return "back", r.err
}

// A refund went out for what the error of an order lists as not given back, and nobody knows whether
// it worked, or what it was for. The error has to say so. The check hears an error that does not, and
// one that has a doubt of its own.
func TestADoubtThatTheErrorHidesIsHeard(t *testing.T) {
	const (
		hidesDoubt  = "the error of the run says that something was not given back, and nobody knows whether it was"
		hidesRefund = "the error of the run says that a call was not given back, and hides the refund of it"
		doubts      = "the error of the run says that something may have been given back, and Standings says that it was not"
		words       = " (it may have been given back)"
	)
	no, lost := workflow.Permanent(errors.New("the bank is closed")), errors.New("no reply")
	// pay charges, and makes a refund of it that ends with err.
	pay := func(ctx workflow.Ctx, in string, err error) error {
		if _, err := workflow.Do(ctx, "charge", act("charge"), in); err != nil {
			return err
		}
		paid, _ := workflow.LastCall(ctx)
		_, err = workflow.Do(workflow.Compensating(ctx, paid), "refund", refund{err}, in)
		return err
	}
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) { return "", pay(ctx, in, no) })
	for _, c := range []struct {
		name string
		does func(workflow.Ctx, string) error // it has to fail, but for the last call
		left string                           // what the error lists
		want []string                         // what the check hears when it is listed without a doubt
	}{
		{"its own refund got no answer", func(ctx workflow.Ctx, in string) error { return pay(ctx, in, lost) }, "charge#0", []string{hidesRefund}},
		{"its own refund was refused", func(ctx workflow.Ctx, in string) error { return pay(ctx, in, no) }, "charge#0", nil},
		{"the refund of the child was refused, and its own is done", func(ctx workflow.Ctx, in string) error {
			_, err := workflow.Call(ctx, "parcel", parcel, in)
			paid, _ := workflow.LastCall(ctx)
			if _, err := workflow.Do(workflow.Compensating(ctx, paid), "transfer", act("transfer"), in); err != nil {
				return nil // the setting fails
			}
			return err
		}, "parcel#0/charge#0", []string{hidesDoubt}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, store := context.Background(), journal.NewMemoryJournal()
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if err := c.does(ctx, in); err == nil {
					return "", errors.New("setting: nothing was refused")
				}
				return "", workflow.Permanent(errors.New("no courier goes there"))
			})
			_, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o"))
			if failed == nil || !strings.Contains(failed.Error(), "; not given back: "+c.left) {
				t.Fatalf("setting: the order ended with %v", failed)
			}
			if got := kinds(ctx, t, store); len(got) > 0 {
				t.Errorf("the error is as the library wrote it, and the check says %q:\n%v", got, failed)
			}
			if got := kinds(ctx, t, liar{store, journal.CodePartial, c.left}); !slices.Equal(got, c.want) {
				t.Errorf("of a list without a doubt the check says %q, want %q", got, c.want)
			}
			want := []string{doubts}
			if c.want != nil {
				want = nil
			}
			if got := kinds(ctx, t, liar{store, journal.CodePartial, c.left + words}); !slices.Equal(got, want) {
				t.Errorf("of a list with a doubt the check says %q, want %q", got, want)
			}
		})
	}
}
