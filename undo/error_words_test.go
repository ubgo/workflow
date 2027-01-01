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

// What the error of a run says of what it left.
const (
	whatHolds   = " (undo.Plan says what does)"
	nothingLeft = "; nothing of that is left"
)

// onList is how such an error names these.
func onList(names ...string) string {
	return "; may still stand: " + strings.Join(names, ", ") + whatHolds
}

// An order has a parcel, which pays two things, may give them back itself, and ends done.
// Then the order fails and gives nothing back. Its error names the parcel whenever Standings has
// one of the payments below it that is not surely back.
// Spawn: the parcel is an item of a group.
func TestAnErrorNamesAChildThatMayHaveLeftSomething(t *testing.T) {
	lost := errors.New("no reply")
	for name, c := range map[string]struct {
		backs map[string]error // the parcel gives this back, and the provider says so
		words []journal.Undone // of a and b, by Standings
	}{
		"it gave nothing back":              {nil, []journal.Undone{"", ""}},
		"both refunds got no answer":        {map[string]error{"a": lost, "b": lost}, []journal.Undone{"unknown", "unknown"}},
		"one refund got no answer":          {map[string]error{"a": lost}, []journal.Undone{"unknown", ""}},
		"one is back":                       {map[string]error{"a": nil}, []journal.Undone{"done", ""}},
		"one is back, the other may be":     {map[string]error{"a": nil, "b": lost}, []journal.Undone{"done", "unknown"}},
		"both are back, so nothing is left": {map[string]error{"a": nil, "b": nil}, []journal.Undone{"done", "done"}},
	} {
		for _, by := range []string{"Call", "Spawn"} {
			t.Run(by+", "+name, func(t *testing.T) {
				ctx, store := context.Background(), newStore()
				pay := act{name: "pay", keyed: true, book: &book{}}
				parcel := workflow.Define("parcel", func(ctx workflow.Ctx, _ string) (string, error) {
					for _, in := range []string{"a", "b"} {
						if _, err := workflow.Do(ctx, "pay-"+in, sendsKey{pay}, in); err != nil {
							return "", err
						}
						paid, _ := workflow.LastCall(ctx)
						if says, ok := c.backs[in]; ok {
							refund := act{name: "refund", keyed: true, fail: func(string) error { return says }}
							_, _ = workflow.Do(workflow.Compensating(ctx, paid), "refund-"+in, sendsKey{refund}, in)
						}
					}
					return "sent", nil
				})
				order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					if by == "Call" {
						if _, err := workflow.Call(ctx, "parcel", parcel, in); err != nil {
							return "", err
						}
					} else {
						g, err := workflow.Spawn(ctx, "parcel", parcel, []string{in})
						if err != nil {
							return "", err
						}
						if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
							return "", err
						}
					}
					return "", workflow.Permanent(errors.New("no courier"))
				})
				_, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o"))
				words := map[string]journal.Undone{}
				if err := journal.Standings(func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }, "o", func(s journal.Standing) error {
					words[s.Record.ID] = s.Word
					return nil
				}); err != nil || words["pay-a"] != c.words[0] || words["pay-b"] != c.words[1] {
					t.Fatalf("setting: Standings says %q, want %q: %v", words, c.words, err)
				}
				want, isBack := "no courier"+onList("parcel#0"), c.words[0] == journal.UndoneDone && c.words[1] == journal.UndoneDone
				if isBack {
					want = "no courier"
				}
				if failed == nil || failed.Error() != want || workflow.IsPermanent(failed) != isBack {
					t.Errorf("the error is %q, permanent %v, want %q", failed, workflow.IsPermanent(failed), want)
				}
			})
		}
	}
}

// The order paid, was reset with a new key, and paid once more, each time by a child. The
// refund of the second got no answer. The first stands, and the error names both.
func TestAnErrorNamesTheRunThatANewKeyReplaced(t *testing.T) {
	ctx, store, again := context.Background(), newStore(), false
	pay := act{name: "pay", keyed: true, book: &book{}}
	refund := act{name: "refund", keyed: true, fail: func(string) error { return errors.New("no reply") }}
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "pay", sendsKey{pay}, in)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "parcel", parcel, in); err != nil {
			return "", err
		}
		sent, _ := workflow.LastCall(ctx)
		if again {
			_, _ = workflow.Do(workflow.Compensating(ctx, sent), "refund", sendsKey{refund}, in)
		}
		return "", workflow.Permanent(errors.New("no courier"))
	})
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
	if _, err := workflow.RunInline(ctx, order, "o1", opts...); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	again = true
	_, err := workflow.RunInline(ctx, order, "o1", append(opts, workflow.ResetFrom("parcel#0"), workflow.NextKey("parcel#0"))...)
	if want := onList("parcel#0", "parcel#0 of attempt 1"); err == nil || !strings.HasSuffix(err.Error(), want) {
		t.Errorf("the error is %v, want it to end with %q", err, want)
	}
}

// A parcel pays two suppliers, each an item of a Spawn. The second gives its payment back and
// gets no answer, all end done, and the order gives the parcel back. The payment that may still stand has the name
// of its item, in the error, in Standings and in the plan of undo, and undo.Skip takes each.
func TestSkipTakesTheNamesThatAPersonReads(t *testing.T) {
	ctx, store := context.Background(), newStore()
	pay, refund := act{name: "pay", keyed: true, book: &book{}}, act{name: "refund", keyed: true}
	back := act{name: "back", keyed: true, fail: func(string) error { return errors.New("no reply") }}
	supplier := workflow.Define("supplier", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "pay", sendsKey{pay}, in)
		if err == nil && in == "roof" {
			sent, _ := workflow.LastCall(ctx)
			_, _ = workflow.Do(workflow.Compensating(ctx, sent), "back", sendsKey{back}, in)
		}
		return out, err
	})
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, _ string) (string, error) {
		g, err := workflow.Spawn(ctx, "suppliers", supplier, []string{"panels", "roof"})
		if err != nil {
			return "", err
		}
		_, err = workflow.Wait(ctx, "all", g.Done())
		return "sent", err
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "parcel", parcel, in); err != nil {
			return "", err
		}
		sent, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, sent), "refund", sendsKey{refund}, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier"))
	})
	_, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o"))
	if failed == nil {
		t.Fatal("setting: the order did not fail")
	}
	_, list, _ := strings.Cut(failed.Error(), "; may still stand: ")
	names := map[string]string{"the error": strings.TrimSuffix(list, whatHolds)}
	if err := journal.Standings(func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }, "o", func(s journal.Standing) error {
		if s.Word == journal.UndoneUnknown {
			names["Standings"] = s.Path + "/" + s.Record.Key
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	p, err := undo.Plan(ctx, store, "o", actions(t, pay))
	if !errors.Is(err, undo.ErrNotCovered) || len(p.NotCovered) != 1 || len(names) != 2 {
		t.Fatalf("setting: the plan does not cover %v (%v), names %q", p.NotCovered, err, names)
	}
	for who, name := range names {
		if name != p.NotCovered[0].Key {
			t.Errorf("%s names %q, and the plan %q", who, name, p.NotCovered[0].Key)
		}
		if _, err := undo.Plan(ctx, store, "o", actions(t, pay), undo.Skip(name)); err != nil {
			t.Errorf("Skip does not take the name %q of %s: %v", name, who, err)
		}
	}
}

// The order paid twice, the second time after a reset with a new key, and its error names
// "pay#0 of attempt 1", which is no name that Skip takes. A person who copies it undoes
// nothing, and the refusal has the right name. So it is in a generation that has ended.
func TestSkipAnswersTheNameOfAnOlderAttemptWithItsOwn(t *testing.T) {
	for name, c := range map[string]struct {
		goesOn       bool   // the order continues as new after it paid the second time, and fails there
		newer, older string // the payments, as Skip takes them
	}{
		"the generation that failed": {newer: "pay#0", older: "a1/pay#0"},
		"one that has ended":         {goesOn: true, newer: "g1/pay#0", older: "g1/a1/pay#0"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store, pay, again := context.Background(), newStore(), act{name: "pay", keyed: true, book: &book{}}, false
			var order workflow.Flow[string, string]
			order = workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if in != "next" {
					if _, err := workflow.Do(ctx, "pay", sendsKey{pay}, in); err != nil {
						return "", err
					}
				}
				if c.goesOn && again && in != "next" {
					return "", order.ContinueAsNew(ctx, "next")
				}
				return "", workflow.Permanent(errors.New("no courier"))
			})
			opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
			if _, err := workflow.RunInline(ctx, order, "o1", opts...); err == nil {
				t.Fatal("setting: the order did not fail")
			}
			again = true
			_, failed := workflow.RunInline(ctx, order, "o1", append(opts, workflow.ResetFrom("pay#0"), workflow.NextKey("pay#0"))...)
			if failed == nil {
				t.Fatal("setting: the order did not fail after the reset")
			}
			_, list, _ := strings.Cut(failed.Error(), "; may still stand: ")
			names := strings.Split(strings.TrimSuffix(list, whatHolds), ", ")
			if want := []string{c.newer, c.newer + " of attempt 1"}; !slices.Equal(names, want) {
				t.Fatalf("the error names %q, want %q", names, want)
			}
			_, err := undo.Run(ctx, store, "o", actions(t, pay), undo.Skip(names[1]))
			if !errors.Is(err, workflow.ErrMisuse) || len(pay.book.list()) != 0 {
				t.Fatalf("Run with the name %q: %v, and it gave back %v", names[1], err, pay.book.list())
			}
			_, known, _ := strings.Cut(err.Error(), "The names that settle something: ")
			if takes := strings.Split(known, ", "); !slices.Equal(takes, []string{c.newer, c.older}) {
				t.Fatalf("the refusal offers %q, want %q and %q", takes, c.newer, c.older)
			}
			// Without " of attempt 1" the name is that of the newer payment: the older one stays open.
			for skipped, open := range map[string]string{c.older: c.newer, c.newer: c.older} {
				p, err := undo.Plan(ctx, store, "o", actions(t, pay), undo.Skip(skipped))
				if err != nil || len(p.Effects) != 1 || p.Effects[0].Key != open || p.Effects[0].Undone {
					t.Errorf("with %s skipped the plan undoes %+v (%v), want %s alone", skipped, p.Effects, err, open)
				}
				if want := []undo.Skipped{{Key: skipped, Action: "pay"}}; !slices.Equal(p.Skipped, want) {
					t.Errorf("the plan says that %v was skipped, want %v", p.Skipped, want)
				}
			}
			res, err := undo.Run(ctx, store, "o", actions(t, pay), undo.Skip(c.newer))
			if want := []undo.Skipped{{Key: c.newer, Action: "pay"}}; err != nil || !slices.Equal(res.Undone, []string{c.older}) || !slices.Equal(res.Skipped, want) {
				t.Errorf("Run undid %v and skipped %v (%v), want %s and %v", res.Undone, res.Skipped, err, c.older, want)
			}
		})
	}
}

// Nobody knows whether a parcel's payment was made: no answer came, and nobody made a refund.
// The parcel ends done, and the order fails. Its error names the parcel: the payment may stand.
func TestAnErrorNamesAChildWithAChargeNobodyKnowsOf(t *testing.T) {
	for name, c := range map[string]struct {
		paysToo bool // another payment of the parcel is made
		isDeep  bool // one run more lies between
		want    string
	}{
		"the one payment":      {want: "parcel#0"},
		"beside one that is":   {paysToo: true, want: "parcel#0"},
		"two levels above":     {isDeep: true, want: "van#0"},
		"both, and two levels": {paysToo: true, isDeep: true, want: "van#0"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store := context.Background(), newStore()
			lost := act{name: "lost", keyed: true, fail: func(string) error { return errors.New("no reply") }}
			parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
				_, _ = workflow.Do(ctx, "lost", sendsKey{lost}, in)
				if c.paysToo {
					return workflow.Do(ctx, "pay", sendsKey{act{name: "pay", keyed: true}}, in)
				}
				return "sent", nil
			})
			van := workflow.Define("van", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "parcel", parcel, in) })
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				id, flow := "parcel", parcel
				if c.isDeep {
					id, flow = "van", van
				}
				if _, err := workflow.Call(ctx, id, flow, in); err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("no courier"))
			})
			_, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o"))
			if want := "no courier" + onList(c.want); failed == nil || failed.Error() != want {
				t.Errorf("the error is %q, want %q", failed, want)
			}
		})
	}
}

// The card of a parcel was refused, and ended done with nothing made. The parcel gave it back
// all the same, and that was refused. After a reset the card paid, and the order gave the
// parcel back. Standings does not take that for sure, since the parcel had tried to give the
// card back itself: so the error of the order has to name the card.
func TestWhatIsBackIsAskedOverEveryAttempt(t *testing.T) {
	ctx, store, attempt := context.Background(), newStore(), 1
	refused := func(string) error { return workflow.Permanent(errors.New("no")) }
	refund := func(ctx workflow.Ctx, id string, fail func(string) error, in string) {
		call, _ := workflow.LastCall(ctx)
		_, _ = workflow.Do(workflow.Compensating(ctx, call), id, sendsKey{act{name: "refund", keyed: true, fail: fail}}, in)
	}
	card := workflow.Define("card", func(ctx workflow.Ctx, in string) (string, error) {
		if attempt == 1 {
			_, _ = workflow.Do(ctx, "card-a", sendsKey{act{name: "pay", keyed: true, fail: refused}}, in)
			return "done", nil
		}
		if _, err := workflow.Do(ctx, "card-b", sendsKey{act{name: "pay", keyed: true}}, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("given up"))
	})
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "card", card, in)
		if attempt == 1 {
			refund(ctx, "card-back", refused, in)
			return "", workflow.Permanent(errors.New("no van"))
		}
		return "", err
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "parcel", parcel, in)
		if attempt == 2 {
			refund(ctx, "all-back", nil, in)
		}
		return "", err
	})
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
	if _, err := workflow.RunInline(ctx, order, "o1", opts...); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	attempt = 2
	_, failed := workflow.RunInline(ctx, order, "o1", append(opts, workflow.ResetFrom("parcel#0"))...)
	var word journal.Undone
	if err := journal.Standings(func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }, "o", func(s journal.Standing) error {
		if s.Record.Key == "card-b#0" {
			word = s.Word
		}
		return nil
	}); err != nil || word != journal.UndoneUnknown {
		t.Fatalf("setting: Standings says %q of the payment, want unknown: %v", word, err)
	}
	want := onList("parcel#0/card#0")
	if failed == nil || !strings.HasSuffix(failed.Error(), want) {
		t.Errorf("the error is %v, want it to end with %q", failed, want)
	}
}
