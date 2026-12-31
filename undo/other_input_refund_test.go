package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// Attempt 1 charges 10. After a reset the order asks for 20 at the same place and is
// refused, and its error names the 10. The flow gives a charge back and links that to the
// refused call. Nobody can tell from the run that it was the 10, so undo asks a person and
// names them, and never gives them back a second time by itself. Without such a refund, or
// when the refused call told of no older one, undo gives the 10 back.
func TestARefundAfterARefusedChargeOfAnotherAmountMayBeOfTheOlderOne(t *testing.T) {
	const refundsIt, leavesIt, newKey, twoResets = "the flow refunds", "the flow does not refund", "NextKey, and the flow refunds", "refused twice, and refunded the second time"
	const noInBody, childGaveBack = "a child that says no in its body", "a child that gave its own charge back"
	for name, asks := range map[string]bool{refundsIt: true, leavesIt: false, newKey: false, twoResets: true} {
		for _, where := range []string{"a call", "a child", noInBody, childGaveBack} {
			inChild := where != "a call"
			t.Run(name+", "+where, func(t *testing.T) {
				ctx, store, b, attempt := context.Background(), newStore(), &book{}, 1
				charge := act{name: "charge", keyed: true, book: b, fail: func(amount string) error {
					if amount == "20" {
						return workflow.Permanent(errors.New("declined"))
					}
					return nil
				}}
				pay := workflow.Define("pay", func(ctx workflow.Ctx, amount string) (string, error) {
					if amount == "20" && where == noInBody {
						return "", workflow.Permanent(errors.New("sold out"))
					}
					if amount == "20" && where == childGaveBack {
						if _, err := workflow.Do(ctx, "card", act{name: "other.bank", keyed: true}, amount); err != nil {
							return "", err
						}
						card, _ := workflow.LastCall(ctx)
						if _, err := workflow.Do(workflow.Compensating(ctx, card), "back", act{name: "back", keyed: true}, amount); err != nil {
							return "", err
						}
						return "", workflow.Permanent(errors.New("sold out"))
					}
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
				ran := 0
				run := func(more ...workflow.InlineOption) {
					t.Helper()
					_, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("o"))...)
					if v, verr := store.View(ctx, "o"); err == nil || verr != nil || v.Attempt != ran+1 {
						t.Fatalf("setting: attempt %d runs and fails: the run is at attempt %d, %v, %v", ran+1, v.Attempt, err, verr)
					}
					ran++
				}
				run()
				again := []workflow.InlineOption{workflow.ResetFrom("charge#0")}
				if name == newKey {
					again = append(again, workflow.NextKey("charge#0"))
				}
				attempt = 2
				run(again...)
				asks := asks
				if name == twoResets && where == childGaveBack { // the second reset would go back over the child's own refund
					_, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"), workflow.ResetFrom("charge#0"))
					if fe := (*journal.ForwardError)(nil); !errors.As(err, &fe) {
						t.Fatalf("setting: the second reset is refused: %v", err)
					}
					asks = false // so the flow refunded nothing
				} else if name == twoResets {
					attempt = 3
					run(workflow.ResetFrom("charge#0"))
				}
				if told := heard != nil && strings.Contains(heard.Error(), "with another input"); told != (name != newKey) {
					t.Fatalf("setting: the flow hears of the older charge: %v: %v", told, heard)
				}

				res, err := undo.Run(ctx, store, "o", actions(t, charge, act{name: "other.bank", keyed: true, book: b}))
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

// Attempt 1 pays 10 in a child. After a reset the child of the 20 takes a fee and is refused
// after that. Its error names the fee and the 10, so a refund that is linked to that call may
// be of either: undo asks a person about the 10, and does not give them back once more. It
// gives them back when the flow refunded nothing, or was told of the fee alone.
func TestARefundOfAChildThatLeftSomethingMayBeOfTheOneBeforeIt(t *testing.T) {
	const refundsIt, leavesIt, newKey = "the flow refunds", "the flow does not refund", "NextKey, and the flow refunds"
	for name, want := range map[string]struct {
		asks bool
		back int
	}{refundsIt: {asks: true}, leavesIt: {back: 2}, newKey: {back: 1}} {
		t.Run(name, func(t *testing.T) {
			ctx, store, b, amount := context.Background(), newStore(), &book{}, "10"
			charge := act{name: "charge", keyed: true, book: b, fail: func(amount string) error {
				if amount == "20" {
					return workflow.Permanent(errors.New("declined"))
				}
				return nil
			}}
			pay := workflow.Define("pay", func(ctx workflow.Ctx, amount string) (string, error) {
				if amount == "20" {
					if _, err := workflow.Do(ctx, "fee", sendsKey{charge}, "1"); err != nil {
						return "", err
					}
				}
				return workflow.Do(ctx, "card", sendsKey{charge}, amount)
			})
			fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
				_, err := workflow.Call(ctx, "charge", pay, amount)
				if err == nil {
					return "", workflow.Permanent(errors.New("no courier"))
				}
				if told := strings.Contains(err.Error(), "with another input"); told != (name != newKey) {
					t.Errorf("setting: the flow hears of the older charge: %v: %v", told, err)
				}
				if refused, _ := workflow.LastCall(ctx); name != leavesIt {
					if _, rerr := workflow.Do(workflow.Compensating(ctx, refused), "refund", act{name: "refund", keyed: true}, "all"); rerr != nil {
						return "", errors.Join(err, rerr)
					}
				}
				return "", err
			})
			opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
			if _, err := workflow.RunInline(ctx, fl, "o1", opts...); err == nil {
				t.Fatal("setting: attempt 1 fails")
			}
			amount = "20"
			opts = append(opts, workflow.ResetFrom("charge#0"))
			if name == newKey {
				opts = append(opts, workflow.NextKey("charge#0"))
			}
			if _, err := workflow.RunInline(ctx, fl, "o1", opts...); err == nil {
				t.Fatal("setting: attempt 2 fails")
			}

			res, err := undo.Run(ctx, store, "o", actions(t, charge))
			var nc *undo.NotCoveredError
			if asks := errors.As(err, &nc); asks != want.asks || !asks && err != nil {
				t.Fatalf("undo asks a person: %v, want %v: %v", asks, want.asks, err)
			}
			if got := b.list(); len(got) != want.back {
				t.Errorf("undo gave back %v, want %d: %v", got, want.back, res.Undone)
			}
			if want.asks && !slices.ContainsFunc(nc.Keys, func(k string) bool { return strings.HasPrefix(k, "a1/charge#0") }) {
				t.Errorf("undo asks about %v, want the charge of attempt 1", nc.Keys)
			}
		})
	}
}

// A parcel charges 10. After a reset it asks for 20 and is refused, and then for the 10 again
// under their key. The order gives the parcel back. The last attempt of the parcel holds the
// very charge, so the refund is of that one, and undo asks nobody about the call before it.
func TestTheChargeAskedForAgainSpeaksBeforeTheOneThatWasRefused(t *testing.T) {
	ctx, store, b, attempt := context.Background(), newStore(), &book{}, 1
	charge := act{name: "charge", keyed: true, book: b, fail: func(amount string) error {
		if amount == "20" {
			return workflow.Permanent(errors.New("declined"))
		}
		return nil
	}}
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, _ string) (string, error) {
		if attempt == 2 {
			if _, err := workflow.Do(ctx, "charge", sendsKey{charge}, "20"); err == nil {
				return "", errors.New("setting: the 20 are refused")
			}
		}
		if _, err := workflow.Do(ctx, "charge", sendsKey{charge}, "10"); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier"))
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "parcel", parcel, in)
		if sent, _ := workflow.LastCall(ctx); attempt == 2 {
			if _, rerr := workflow.Do(workflow.Compensating(ctx, sent), "refund", act{name: "refund", keyed: true}, "10"); rerr != nil {
				return "", errors.Join(err, rerr)
			}
		}
		return "", err
	})
	for ; attempt < 3; attempt++ {
		opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
		if attempt == 2 {
			opts = append(opts, workflow.ResetFrom("parcel#0"))
		}
		if _, err := workflow.RunInline(ctx, fl, "o1", opts...); err == nil {
			t.Fatal("setting: each attempt fails")
		}
	}
	p, err := undo.Plan(ctx, store, "o", actions(t, charge))
	if err != nil || len(p.Effects) != 0 {
		t.Errorf("the refund gave the one charge back, and undo plans %+v, %v", p, err)
	}
}
