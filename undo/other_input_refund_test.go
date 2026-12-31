package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// Attempt 1 charges 10. After a reset the order asks for 20 at the same place and is
// refused, and its error names the 10. The flow gives a charge back and links that to the
// refused call. Nobody can tell from the run that it was the 10, so undo asks a person and
// names them, and never gives them back a second time by itself. Without such a refund, or
// when the refused call told of no older one, undo gives the 10 back.
func TestARefundAfterARefusedChargeOfAnotherAmountMayBeOfTheOlderOne(t *testing.T) {
	const refundsIt, leavesIt, newKey, twoResets = "the flow refunds", "the flow does not refund", "NextKey, and the flow refunds", "refused twice, and refunded the second time"
	for name, asks := range map[string]bool{refundsIt: true, leavesIt: false, newKey: false, twoResets: true} {
		for where, inChild := range map[string]bool{"a call": false, "a child": true} {
			t.Run(name+", "+where, func(t *testing.T) {
				ctx, store, b, attempt := context.Background(), newStore(), &book{}, 1
				charge := act{name: "charge", keyed: true, book: b, fail: func(amount string) error {
					if amount == "20" {
						return workflow.Permanent(errors.New("declined"))
					}
					return nil
				}}
				pay := workflow.Define("pay", func(ctx workflow.Ctx, amount string) (string, error) {
					return workflow.Do(ctx, "card", sendsKey{charge}, amount)
				})
				var heard error
				fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
					amount := "10"
					if attempt > 1 {
						amount = "20"
					}
					var err error
					if inChild {
						_, err = workflow.Call(ctx, "charge", pay, amount)
					} else {
						_, err = workflow.Do(ctx, "charge", sendsKey{charge}, amount)
					}
					if err == nil {
						return "", workflow.Permanent(errors.New("no courier"))
					}
					heard = err
					if refused, _ := workflow.LastCall(ctx); name == refundsIt || name == newKey || name == twoResets && attempt == 3 {
						if _, rerr := workflow.Do(workflow.Compensating(ctx, refused), "refund", act{name: "refund", keyed: true}, "10"); rerr != nil {
							return "", errors.Join(err, rerr)
						}
					}
					return "", err
				})
				run := func(more ...workflow.InlineOption) {
					t.Helper()
					if _, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("o"))...); err == nil {
						t.Fatal("setting: each attempt fails")
					}
				}
				run()
				again := []workflow.InlineOption{workflow.ResetFrom("charge#0")}
				if name == newKey {
					again = append(again, workflow.NextKey("charge#0"))
				}
				attempt = 2
				run(again...)
				if name == twoResets {
					attempt = 3
					run(workflow.ResetFrom("charge#0"))
				}
				if told := heard != nil && strings.Contains(heard.Error(), "with another input"); told != (name != newKey) {
					t.Fatalf("setting: the flow hears of the older charge: %v: %v", told, heard)
				}

				res, err := undo.Run(ctx, store, "o", actions(t, charge))
				var nc *undo.NotCoveredError
				if errors.As(err, &nc) != asks {
					t.Fatalf("undo asks a person: %v, want %v: %v", !asks, asks, err)
				}
				if !asks {
					if err != nil || len(b.list()) != 1 {
						t.Errorf("undo gave back %v, want the one charge: %v, %v", b.list(), res.Undone, err)
					}
					return
				}
				if len(b.list()) != 0 {
					t.Errorf("undo gave the charge back by itself, and the flow may have: %v", b.list())
				}
				if !slices.ContainsFunc(nc.Keys, func(k string) bool { return strings.HasPrefix(k, "a1/charge#0") }) {
					t.Errorf("undo asks about %v, want the charge of attempt 1", nc.Keys)
				}
			})
		}
	}
}
