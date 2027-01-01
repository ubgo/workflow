package undo_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// The card is refused, and after a reset it pays 10 under the next key. After one more reset the
// order asks for 20 at the same place and is refused. The flow hears that an earlier attempt
// charged with another input, gives that back and links it. Undo cannot be sure of it and asks a
// person. It has to say the same once the order has gone on with ContinueAsNew: the history of
// the attempt does not keep how often the key of the 10 was raised, and undo took the refund for
// one of something else. Older code kept no such count, so without it undo asks too.
func TestARefundOfAnotherAmountIsNotForgottenInTheNextGeneration(t *testing.T) {
	const older = "the order continues as new, and older code saved it"
	for name, goesOn := range map[string]bool{"the order ends": false, "the order continues as new": true, older: true} {
		t.Run(name, func(t *testing.T) {
			ctx, store, b, attempt, refunds := context.Background(), newStore(), &book{}, 1, 0
			charge := act{name: "charge", keyed: true, book: b, fail: func(amount string) error {
				if attempt == 1 || amount == "20" {
					return workflow.Permanent(errors.New("declined"))
				}
				return nil
			}}
			refund := act{name: "refund", keyed: true, runs: &refunds}
			noCourier := act{name: "ship", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("no courier")) }}
			var heard error
			var fl workflow.Flow[int, string]
			fl = workflow.Define("order", func(ctx workflow.Ctx, month int) (string, error) {
				if month > 1 {
					return workflow.Do(ctx, "look", readOnly{}, "the next month") // a body without a call would be a question of its own
				}
				amount := "10"
				if attempt == 3 {
					amount = "20"
				}
				if _, err := workflow.Do(ctx, "charge", sendsKey{charge}, amount); err != nil {
					heard = err
					if attempt < 3 {
						return "", err
					}
					refused, _ := workflow.LastCall(ctx)
					if _, err := workflow.Do(workflow.Compensating(ctx, refused), "refund", refund, "10"); err != nil {
						return "", err
					}
					if goesOn {
						return "", fl.ContinueAsNew(ctx, month+1)
					}
					return "closed", nil
				}
				return workflow.Do(ctx, "ship", sendsKey{noCourier}, amount)
			})
			for ; attempt <= 3; attempt++ {
				opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
				if attempt > 1 {
					opts = append(opts, workflow.ResetFrom("charge#0"))
				}
				if _, err := workflow.RunInline(ctx, fl, 1, opts...); (err == nil) != (attempt == 3) {
					t.Fatalf("setting: attempt %d ended with %v", attempt, err)
				}
			}
			v, err := store.View(ctx, "o")
			if err != nil || v.Status != journal.RunDone || v.Attempt != 3 || (v.Generation == 2) != goesOn || refunds != 1 {
				t.Fatalf("setting: %v, %s, attempt %d, generation %d, %d refunds", err, v.Status, v.Attempt, v.Generation, refunds)
			}
			if heard == nil || !strings.Contains(heard.Error(), "an earlier attempt did it with another input") {
				t.Fatalf("setting: the flow does not hear of the 10: %v", heard)
			}
			sentAgain := false // the 10 were charged under the second key
			for _, s := range v.Past {
				sentAgain = sentAgain || s.Attempt == 2 && len(s.Declines) > 0
			}
			if !sentAgain {
				t.Fatal("setting: attempt 2 did not charge under a raised key")
			}

			var saved journal.InlineStore = store
			if name == older {
				saved = withoutCounts{store}
			}
			res, err := undo.Run(ctx, saved, "o", actions(t, charge))
			if got := b.list(); len(got) != 0 {
				t.Errorf("the flow gave the 10 back, and undo gave them back once more: %v, %v", got, res.Undone)
			}
			var asks *undo.NotCoveredError
			if !errors.As(err, &asks) || len(asks.Keys) != 1 || !strings.HasSuffix(asks.Keys[0], "a2/charge#0") {
				t.Errorf("undo asks nobody about the 10 of attempt 2: %v", err)
			}
		})
	}
}

// withoutCounts is a store whose history was saved by code that kept of an attempt only the
// counts of its own requests. Here the third attempt is the one.
type withoutCounts struct{ testStore }

func (s withoutCounts) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := s.testStore.View(ctx, run)
	v.Past = slices.Clone(v.Past)
	for i := range v.Past {
		if v.Past[i].Attempt == 3 {
			v.Past[i].Declines = nil
		}
	}
	return v, err
}

// The order charged 10, and a person reset it with NextKey, so the 10 are left to undo. The next
// attempt asks for 20, is refused and hears nothing of the 10. What it gives back by a link to
// that call is none of them, also once it has gone on with ContinueAsNew.
func TestAReplacedChargeIsStillReplacedInTheNextGeneration(t *testing.T) {
	for name, goesOn := range map[string]bool{"the order ends": false, "the order continues as new": true} {
		t.Run(name, func(t *testing.T) {
			ctx, store, b, attempt := context.Background(), newStore(), &book{}, 1
			charge := act{name: "charge", keyed: true, book: b, fail: func(amount string) error {
				if amount == "20" {
					return workflow.Permanent(errors.New("declined"))
				}
				return nil
			}}
			var heard error
			var fl workflow.Flow[int, string]
			fl = workflow.Define("order", func(ctx workflow.Ctx, month int) (string, error) {
				if month > 1 {
					return workflow.Do(ctx, "look", readOnly{}, "the next month")
				}
				amount := map[int]string{1: "10", 2: "20"}[attempt]
				if _, heard = workflow.Do(ctx, "charge", sendsKey{charge}, amount); heard == nil {
					return "", workflow.Permanent(errors.New("no courier"))
				}
				refused, _ := workflow.LastCall(ctx)
				if _, err := workflow.Do(workflow.Compensating(ctx, refused), "release", act{name: "release", keyed: true}, amount); err != nil {
					return "", err
				}
				if goesOn {
					return "", fl.ContinueAsNew(ctx, month+1)
				}
				return "closed", nil
			})
			opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
			if _, err := workflow.RunInline(ctx, fl, 1, opts...); err == nil || heard != nil {
				t.Fatalf("setting: attempt 1: %v, the flow heard %v", err, heard)
			}
			attempt = 2
			if _, err := workflow.RunInline(ctx, fl, 1, append(opts, workflow.ResetFrom("charge#0"), workflow.NextKey("charge#0"))...); err != nil || !workflow.IsPermanent(heard) {
				t.Fatalf("setting: attempt 2: %v, the flow heard %v", err, heard)
			}
			res, err := undo.Run(ctx, store, "o", actions(t, charge))
			if got := b.list(); err != nil || len(got) != 1 {
				t.Errorf("the 10 stand, and undo gave back %v (%v), and says given back: %v", got, err, res.GivenBack)
			}
		})
	}
}

// A charge without a key gets no answer. The next release sends a key, and after a reset the bank
// refuses. The flow hears that an earlier attempt sent it with no key and got no answer, gives
// that back, and links the refund. That is the same order whether or not the second attempt sends
// a key: the plan has to name the refund, and who waits for the order must not hear that the
// charge may still stand.
func TestARefundOfAChargeThatWentOutWithNoKey(t *testing.T) {
	for name, keyedNow := range map[string]bool{"no key in the second attempt": false, "a key in the second attempt": true} {
		for _, isBelow := range []bool{false, true} {
			t.Run(name+map[bool]string{true: ", in a child"}[isBelow], func(t *testing.T) {
				ctx, store, attempt, refunds, isKeyed := context.Background(), newStore(), 1, 0, false
				charge := act{name: "charge", book: &book{}, keyedBy: &isKeyed, fail: func(string) error {
					if attempt == 1 {
						return errors.New("no answer")
					}
					return workflow.Permanent(errors.New("declined"))
				}}
				refund := act{name: "refund", keyed: true, runs: &refunds}
				var heard error
				pays := func(ctx workflow.Ctx, in string) (string, error) {
					_, err := workflow.Do(ctx, "charge", sendsKey{charge}, in)
					if heard = err; attempt == 1 {
						return "", err
					}
					refused, _ := workflow.LastCall(ctx)
					if _, err := workflow.Do(workflow.Compensating(ctx, refused), "refund", refund, in); err != nil {
						return "", err
					}
					return "", workflow.Permanent(errors.New("the order is closed"))
				}
				fl, from := workflow.Define("order", pays), "charge#0"
				if isBelow {
					pay := workflow.Define("pay", pays)
					from = "pay#0"
					fl = workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", pay, in) })
				}
				opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
				if _, err := workflow.RunInline(ctx, fl, "10", opts...); err == nil || heard == nil {
					t.Fatalf("setting: attempt 1 ended with %v, the flow heard %v", err, heard)
				}
				attempt, isKeyed = 2, keyedNow
				_, ended := workflow.RunInline(ctx, fl, "10", append(opts, workflow.ResetFrom(from))...)
				if ended == nil || refunds != 1 || heard == nil || !strings.Contains(heard.Error(), "an earlier attempt sent it") || !strings.Contains(heard.Error(), "got no answer") {
					t.Fatalf("setting: %v, %d refunds, the flow heard %v", ended, refunds, heard)
				}

				if !workflow.IsPermanent(ended) || strings.Contains(ended.Error(), "may still stand") {
					t.Errorf("the charge was given back, and the order says: %v", ended)
				}
				p, err := undo.Plan(ctx, store, "o", actions(t, charge))
				isBack := slices.ContainsFunc(p.GivenBack, func(g undo.GivenBack) bool { return strings.HasSuffix(g.By, "refund#0") })
				if !isBack && (err == nil || !strings.Contains(err.Error(), "refund#0")) {
					t.Errorf("undo hides the refund that the flow made for it: given back %v, %v", p.GivenBack, err)
				}
			})
		}
	}
}

// A charge is done, and a person resets with NextKey: the old charge is left to undo. The new
// request is refused, and the flow hears a clear no. What it then gives back by a link to that call
// is none of the old charge. That holds also when the action sends no key any more.
func TestARefundAfterNextKeyIsNotOfTheReplacedCharge(t *testing.T) {
	for name, keyedNow := range map[string]bool{"a key in the second attempt": true, "no key in the second attempt": false} {
		t.Run(name, func(t *testing.T) {
			ctx, store, b, attempt, isKeyed := context.Background(), newStore(), &book{}, 1, true
			charge := act{name: "charge", book: b, keyedBy: &isKeyed, fail: func(string) error {
				if attempt == 2 {
					return workflow.Permanent(errors.New("declined"))
				}
				return nil
			}}
			var heard error
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", sendsKey{charge}, in); err != nil {
					heard = err
					refused, _ := workflow.LastCall(ctx)
					_, rerr := workflow.Do(workflow.Compensating(ctx, refused), "release", act{name: "release", keyed: true}, in)
					return "", errors.Join(err, rerr)
				}
				return "", workflow.Permanent(errors.New("no courier"))
			})
			opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
			if _, err := workflow.RunInline(ctx, fl, "10", opts...); err == nil || heard != nil {
				t.Fatalf("setting: attempt 1: %v, the flow heard %v", err, heard)
			}
			attempt, isKeyed = 2, keyedNow
			if _, err := workflow.RunInline(ctx, fl, "10", append(opts, workflow.ResetFrom("charge#0"), workflow.NextKey("charge#0"))...); err == nil || !workflow.IsPermanent(heard) {
				t.Fatalf("setting: attempt 2: %v, the flow heard %v", err, heard)
			}
			res, err := undo.Run(ctx, store, "o", actions(t, charge))
			if got := b.list(); err != nil || len(got) != 1 {
				t.Errorf("the first charge stands, and undo gave back %v (%v), and says given back: %v", got, err, res.GivenBack)
			}
		})
	}
}

// A refund that is linked to a refused call speaks for a charge of an older attempt exactly when
// the error of that call told the flow of it: whichever of the two sent a key, or read it,
// whichever action they name, and also when a person gave the request a new key.
func TestARefundSpeaksForWhatTheFlowWasToldOf(t *testing.T) {
	const sent, unread, none = "its key", "a key that it does not read", "no key"
	told, untold := 0, 0
	for _, was := range []string{sent, unread, none} {
		for _, is := range []string{sent, unread, none} {
			for _, done := range []bool{true, false} {
				for _, action := range []string{"charge", "pay"} {
					for _, next := range []bool{false, true} {
						if next && was == none { // it has no key that could be a new one
							continue
						}
						name := fmt.Sprintf("%s then %s, done %v, then %s, NextKey %v", was, is, done, action, next)
						t.Run(name, func(t *testing.T) {
							ctx, store, attempt := context.Background(), newStore(), 1
							charge := func(name, sends string, fail error) workflow.Action[string, string] {
								a := act{name: name, keyed: sends != none, book: &book{}, fail: func(string) error { return fail }}
								if sends == sent {
									return sendsKey{a}
								}
								return a
							}
							noAnswer := errors.New("no answer")
							if done {
								noAnswer = nil
							}
							first, second := charge("charge", was, noAnswer), charge(action, is, workflow.Permanent(errors.New("declined")))
							var heard error
							fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
								if attempt == 1 {
									_, err := workflow.Do(ctx, "charge", first, in)
									return "", errors.Join(err, errors.New("no courier"))
								}
								_, heard = workflow.Do(ctx, "charge", second, in)
								refused, _ := workflow.LastCall(ctx)
								_, err := workflow.Do(workflow.Compensating(ctx, refused), "refund", act{name: "refund", keyed: true}, in)
								return "", errors.Join(heard, err)
							})
							opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
							if _, err := workflow.RunInline(ctx, fl, "10", opts...); err == nil {
								t.Fatal("setting: attempt 1 is done")
							}
							attempt, opts = 2, append(opts, workflow.ResetFrom("charge#0"))
							if next {
								opts = append(opts, workflow.NextKey("charge#0"))
							}
							if _, err := workflow.RunInline(ctx, fl, "10", opts...); err == nil || heard == nil {
								t.Fatalf("setting: attempt 2: %v, the flow heard %v", err, heard)
							}
							isTold, stands, word := strings.Contains(heard.Error(), "an earlier attempt"), false, journal.Undone("")
							read := func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }
							if err := journal.Standings(read, "o", func(s journal.Standing) error {
								if s.Attempt == 1 && s.Record.Key == "charge#0" {
									stands, word = true, s.Word
								}
								return nil
							}); err != nil {
								t.Fatal(err)
							}
							if isTold {
								told++
							} else {
								untold++
							}
							if isTold && !stands || stands && isTold != (word != "") {
								t.Errorf("the flow heard %q; the first charge stands %v, and the refund is %q of it", heard, stands, word)
							}
						})
					}
				}
			}
		}
	}
	if told == 0 || untold == 0 {
		t.Fatalf("setting: the flow was told %d times, and not %d times", told, untold)
	}
}
