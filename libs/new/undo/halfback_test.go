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

// The doc of workflow.Compensating names two ways when one of several things does not
// go back. A flow that goes on with the others leaves a run that no reset repairs, and
// Run gives back the one that is left. A flow that stops at the first one is reset from
// that call. A give-back without the link is work like any other to Run, which refuses
// over it; with that one alone in Skip, it gives the same back again.
func TestWhenOneOfSeveralIsNotGivenBack(t *testing.T) {
	type giveBack struct {
		goOn, unlinked bool
		err            error // of the refund, the first time
	}
	no, lost := workflow.Permanent(errors.New("the bank is closed")), errors.New("no reply")
	for name, c := range map[string]struct {
		giveBack
		resets bool     // a reset from the refund gives both back
		skip   []string // named to Run
		undone []string // by Run
		over   []string // what Run refuses over
	}{
		"goes on after a no":               {giveBack{goOn: true, err: no}, false, nil, []string{"charge#0"}, nil},
		"goes on, and nobody knows":        {giveBack{goOn: true, err: lost}, false, nil, nil, []string{"charge#0"}},
		"goes on, a person asked the bank": {giveBack{goOn: true, err: lost}, false, []string{"charge#0"}, nil, nil},
		"stops after a no":                 {giveBack{err: no}, true, nil, nil, nil},
		"stops, and nobody knows":          {giveBack{err: lost}, true, nil, nil, nil},
		"gives back without the link":      {giveBack{goOn: true, unlinked: true}, false, nil, nil, []string{"refund#0", "release#0"}},
		"no link, the give-backs in Skip":  {giveBack{goOn: true, unlinked: true}, false, []string{"refund#0", "release#0"}, []string{"charge#0", "hold#0"}, nil},
		"no link, all in Skip":             {giveBack{goOn: true, unlinked: true}, false, []string{"refund#0", "release#0", "charge#0", "hold#0"}, nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, b, refunds := context.Background(), &book{}, 0
			hold, charge := act{name: "hold", keyed: true, book: b}, act{name: "charge", keyed: true, book: b}
			release := act{name: "release", keyed: true}
			refund := act{name: "refund", keyed: true, fail: func(string) error {
				if refunds++; refunds == 1 {
					return c.err
				}
				return nil
			}}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				var back []func() error // newest first
				for _, step := range []struct {
					id         string
					does, undo act
				}{{"hold", hold, release}, {"charge", charge, refund}} {
					if _, err := workflow.Do(ctx, step.id, step.does, in); err != nil {
						return "", err
					}
					made, _ := workflow.LastCall(ctx)
					back = slices.Insert(back, 0, func() error {
						on := ctx
						if !c.unlinked {
							on = workflow.Compensating(ctx, made)
						}
						_, err := workflow.Do(on, step.undo.name, step.undo, in)
						return err
					})
				}
				err := errors.New("no courier")
				for _, giveBack := range back {
					berr := giveBack()
					err = errors.Join(err, berr)
					if berr != nil && !c.goOn {
						break
					}
				}
				return "", err
			})
			store := newStore()
			run := func(opts ...workflow.InlineOption) error {
				_, err := workflow.RunInline(ctx, fl, "o1", append(opts, workflow.Store(store), workflow.RunIDOf("order-1"))...)
				return err
			}
			if err := run(); err == nil {
				t.Fatal("the order did not fail")
			}
			if !c.unlinked {
				var forward *journal.ForwardError
				if err := run(workflow.ResetFrom("refund#0")); errors.As(err, &forward) == c.resets {
					t.Fatalf("a reset from the refund: %v", err)
				}
				if want := map[bool]int{true: 2, false: 1}[c.resets]; refunds != want {
					t.Fatalf("the refund was asked for %d times, want %d", refunds, want)
				}
			}
			for range 2 { // the second round gives nothing back again
				res, err := undo.Run(ctx, store, "order-1", actions(t, hold, charge), undo.Skip(c.skip...))
				if c.over != nil {
					var not *undo.NotCoveredError
					if !errors.As(err, &not) || !slices.Equal(not.Keys, c.over) {
						t.Fatalf("Run: %v, want a refusal over %v", err, c.over)
					}
				} else if err != nil || !slices.Equal(res.Undone, c.undone) {
					t.Fatalf("undone %v, %v, want %v", res.Undone, err, c.undone)
				}
			}
			if len(b.list()) != len(c.undone) {
				t.Fatalf("gave back %v, want %v", b.list(), c.undone)
			}
		})
	}
}
