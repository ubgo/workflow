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

const (
	maybeBack  = " (it may have been given back)"
	partlyBack = " (a part of it may have been given back)"
)

// An order has a parcel, which pays two things, may give them back itself, and ends done.
// Then the order fails and gives nothing back. Its error says of the parcel what Standings
// says of the payments below it: a person who reads that one stands gives it back by hand.
// Spawn: the parcel is an item of a group.
func TestAnErrorSaysWhatAChildKnowsOfItsOwnRefunds(t *testing.T) {
	lost := errors.New("no reply")
	for name, c := range map[string]struct {
		backs map[string]error // the parcel gives this back, and the provider says so
		want  string           // behind the name of the parcel
		words []journal.Undone // of a and b
	}{
		"it gave nothing back":              {nil, "", []journal.Undone{"", ""}},
		"both refunds got no answer":        {map[string]error{"a": lost, "b": lost}, maybeBack, []journal.Undone{"unknown", "unknown"}},
		"one refund got no answer":          {map[string]error{"a": lost}, partlyBack, []journal.Undone{"unknown", ""}},
		"one is back":                       {map[string]error{"a": nil}, partlyBack, []journal.Undone{"done", ""}},
		"one is back, the other may be":     {map[string]error{"a": nil, "b": lost}, maybeBack, []journal.Undone{"done", "unknown"}},
		"both are back, so nothing is left": {map[string]error{"a": nil, "b": nil}, "-", []journal.Undone{"done", "done"}},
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
				want := "no courier; not given back: parcel#0" + c.want
				if c.want == "-" {
					want = "no courier"
				}
				if failed == nil || failed.Error() != want {
					t.Errorf("the error is %q, want %q", failed, want)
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
	if want := "; not given back: parcel#0" + maybeBack + ", parcel#0 of attempt 1"; err == nil || !strings.HasSuffix(err.Error(), want) {
		t.Errorf("the error is %v, want it to end with %q", err, want)
	}
}

// A parcel pays two suppliers, each an item of a Spawn. The second fails, the parcel ends
// done, and the order gives the parcel back. The payment that may still stand has the name
// of its item, in the error, in Standings and in the plan of undo, and undo.Skip takes each.
func TestSkipTakesTheNamesThatAPersonReads(t *testing.T) {
	ctx, store := context.Background(), newStore()
	pay, refund := act{name: "pay", keyed: true, book: &book{}}, act{name: "refund", keyed: true}
	supplier := workflow.Define("supplier", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "pay", sendsKey{pay}, in)
		if err == nil && in == "roof" {
			return "", errors.New("too late")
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
	_, list, _ := strings.Cut(failed.Error(), "; not given back: ")
	names := map[string]string{"the error": strings.TrimSuffix(list, maybeBack)}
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
