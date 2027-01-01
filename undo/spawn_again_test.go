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

// An order has a parcel, whose items pay, each in a run of its own. The order goes wrong, is
// reset from the parcel, and asks for the same once more. Now it gives the parcel back. What
// its error says is left is what Standings says: the same item, asked twice, is one item,
// whether the parcel makes it with Call or with Spawn. An item that the second parcel does
// not ask for again is left.
func TestAnItemAskedAgainIsGivenBackOnce(t *testing.T) {
	lost := errors.New("no reply")
	no := workflow.Permanent(errors.New("no money"))
	for name, c := range map[string]struct {
		pays  [2]error // what the provider says to the payment of the first item, in each attempt
		fails [2]bool  // the item fails after it, and the second time the parcel with it
		items [2][]string
		left  bool
	}{
		"paid twice under one key":                 {items: [2][]string{{"a"}, {"a"}}},
		"refused, then paid":                       {pays: [2]error{no, nil}, fails: [2]bool{true, false}, items: [2][]string{{"a"}, {"a"}}},
		"refused, then no answer, and it failed":   {pays: [2]error{no, lost}, fails: [2]bool{true, true}, items: [2][]string{{"a"}, {"a"}}},
		"paid and failed, then paid and failed":    {fails: [2]bool{true, true}, items: [2][]string{{"a"}, {"a"}}},
		"two items, the second is not asked again": {items: [2][]string{{"a", "b"}, {"a"}}, left: true},
		"two items, the first is not asked again":  {items: [2][]string{{"a", "b"}, {"b"}}, left: true},
		"two items, both asked again":              {items: [2][]string{{"a", "b"}, {"a", "b"}}},
	} {
		for _, by := range []string{"Call", "Spawn"} {
			t.Run(by+", "+name, func(t *testing.T) {
				ctx, store, round := context.Background(), newStore(), 0
				pay, refund := act{name: "pay", keyed: true, book: &book{}}, act{name: "refund", keyed: true}
				item := workflow.Define("item", func(ctx workflow.Ctx, in string) (string, error) {
					pay := pay
					if err := c.pays[round]; err != nil {
						pay.fail = func(string) error { return err }
					}
					out, err := workflow.Do(ctx, "pay", sendsKey{pay}, in)
					if err == nil && c.fails[round] {
						return "", errors.New("too late")
					}
					return out, err
				})
				parcel := workflow.Define("parcel", func(ctx workflow.Ctx, _ string) (string, error) {
					bad := 0
					if by == "Call" {
						for _, in := range c.items[round] {
							if _, err := workflow.Call(ctx, "item-"+in, item, in); err != nil {
								bad++
							}
						}
					} else {
						g, err := workflow.Spawn(ctx, "items", item, c.items[round])
						if err != nil {
							return "", err
						}
						all, err := workflow.Wait(ctx, "all", g.Done())
						if err != nil {
							return "", err
						}
						bad = all.Failed
					}
					if bad > 0 && round == 1 {
						return "", errors.New("an item failed")
					}
					return "sent", nil
				})
				order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					_, _ = workflow.Call(ctx, "parcel", parcel, in)
					sent, _ := workflow.LastCall(ctx)
					if round == 1 {
						if _, err := workflow.Do(workflow.Compensating(ctx, sent), "refund", refund, in); err != nil {
							return "", err
						}
					}
					return "", workflow.Permanent(errors.New("no courier"))
				})
				opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
				if _, err := workflow.RunInline(ctx, order, "o1", opts...); err == nil {
					t.Fatal("setting: the order did not fail")
				}
				round = 1
				_, failed := workflow.RunInline(ctx, order, "o1", append(opts, workflow.ResetFrom("parcel#0"))...)
				if failed == nil || !strings.HasPrefix(failed.Error(), "no courier") {
					t.Fatalf("setting: the order ended with %v", failed)
				}
				left := 0
				if err := journal.Standings(func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }, "o", func(s journal.Standing) error {
					if s.Word != journal.UndoneDone && !s.Reached {
						left++
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if left > 0 != c.left {
					t.Errorf("Standings says that %d payments are not back, want some: %v", left, c.left)
				}
				if says := strings.Contains(failed.Error(), "may still stand: "); says != c.left || workflow.IsPermanent(failed) == c.left {
					t.Errorf("the error is %q, permanent %v; want something left: %v", failed, workflow.IsPermanent(failed), c.left)
				}
				p, err := undo.Plan(ctx, store, "o", actions(t, pay))
				if open := err != nil || len(p.Effects) > 0; open != c.left {
					t.Errorf("undo would give back %v, and says %v; want something left: %v", keysOf(p), err, c.left)
				}
			})
		}
	}
}
