package undo_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// Nobody knows whether a charge happened, or whether it is one or two, and nobody knows either whether
// a refund of it worked. Undo sends a person to the provider for it, and has to name the refund: who
// does not look for that gives the money back by hand once more. It does not tell to ask for the
// charge again under its key, since a yes would be about one that is back.
func TestUndoNamesTheRefundThatMayHaveWorked(t *testing.T) {
	noReply := func(string) error { return errors.New("no reply") }
	refund := act{name: "refund", keyed: true, fail: noReply}
	giveBack := func(ctx workflow.Ctx, by act, in string) {
		paid, _ := workflow.LastCall(ctx)
		_, _ = workflow.Do(workflow.Compensating(ctx, paid), "refund", by, in)
	}
	const (
		unknown = "charge#0 (charge, failed: nobody knows whether it happened"
		mayBe   = ", and refund#0 may have given it back, or not: look at the provider"
	)
	for name, c := range map[string]struct {
		charges []act // the charge of each attempt
		isBelow bool  // a child makes it and ends done, and the order gives the child back
		noGives bool  // nobody makes a refund
		want    string
		resets  bool // undo says that a reset asks again under the key
	}{
		"a charge with a key":    {charges: []act{{name: "charge", keyed: true, fail: noReply}}, want: unknown + mayBe},
		"a charge without a key": {charges: []act{{name: "charge", fail: noReply}}, want: unknown + mayBe},
		"a charge of a child":    {charges: []act{{name: "charge", keyed: true, fail: noReply}}, isBelow: true, want: "parcel#0/" + unknown + mayBe},
		"two actions under one key": {charges: []act{{name: "charge", keyed: true}, {name: "newcharge", keyed: true}},
			want: "nobody knows whether that is one effect or two" + mayBe},
		"no refund was made": {charges: []act{{name: "charge", keyed: true, fail: noReply}}, noGives: true, resets: true,
			want: unknown + ": reset the run from there, so that it asks again under the same key, while the provider still knows that key"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store := context.Background(), newStore()
			var known []act
			for attempt, charge := range c.charges {
				charge.book = &book{}
				known = append(known, charge)
				isLast := attempt == len(c.charges)-1
				parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
					_, _ = workflow.Do(ctx, "charge", sendsKey{charge}, in)
					return "sent", nil
				})
				order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					by := refund
					if c.isBelow {
						if _, err := workflow.Call(ctx, "parcel", parcel, in); err != nil {
							return "", err
						}
						by.fail = nil // it worked, and nobody can say whether it was for the charge too
					} else if charge.keyed {
						_, _ = workflow.Do(ctx, "charge", sendsKey{charge}, in)
					} else {
						_, _ = workflow.Do(ctx, "charge", charge, in)
					}
					if isLast && !c.noGives {
						giveBack(ctx, by, in)
					}
					return "", workflow.Permanent(errors.New("no courier goes there"))
				})
				opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
				if attempt > 0 {
					opts = append(opts, workflow.ResetFrom("charge#0"))
				}
				if _, err := workflow.RunInline(ctx, order, "10", opts...); err == nil || !strings.Contains(err.Error(), "no courier") {
					t.Fatalf("setting: the order ended with %v", err)
				}
			}
			_, err := undo.Plan(ctx, store, "o", actions(t, known...))
			if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("undo says %v\nwant %q in it", err, c.want)
			}
			if resets := err != nil && strings.Contains(err.Error(), "reset the run from there"); resets != c.resets {
				t.Errorf("undo tells to ask again under the key: %v, want %v: %v", resets, c.resets, err)
			}
		})
	}
}
