package undo_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// sendsKey is an act that reads its key, as one that sends it does: only then does a no
// speak for the older tries under that key.
type sendsKey struct{ act }

func (a sendsKey) Run(ctx context.Context, in string) (string, error) {
	if _, ok := workflow.CallKey(ctx); !ok {
		return "", errors.New("setting: no key")
	}
	return a.act.Run(ctx, in)
}

// TestOneKeyAtTwoActions: an order charges, and once more after a reset, on code that
// charges with another action under the same id with the same input. That is one key. It may
// be another provider, with a charge of its own, or a new name of the same one. So the no of
// one says nothing of the other, and where both may have charged a person is asked of each.
func TestOneKeyAtTwoActions(t *testing.T) {
	lost := func(string) error { return errors.New("no answer") }
	no := func(string) error { return workflow.Permanent(errors.New("declined")) }
	for name, c := range map[string]struct {
		stripe, adyen func(string) error
		second        string // the action of the second attempt
		refunds       string // "": no refund; "last": the flow gives back the charge of attempt 2
		skip          []string
		asks, undoes  []string
		permanent     bool // the flow heard a clear no
	}{
		"both charged":                       {second: "adyen", asks: []string{"a1/charge#0", "charge#0"}},
		"one got no answer, one charged":     {stripe: lost, second: "adyen", asks: []string{"a1/charge#0", "charge#0"}},
		"one charged, one got no answer":     {adyen: lost, second: "adyen", asks: []string{"a1/charge#0", "charge#0"}},
		"one got no answer, one refused":     {stripe: lost, adyen: no, second: "adyen", asks: []string{"a1/charge#0"}},
		"one charged, one refused":           {adyen: no, second: "adyen", undoes: []string{"a1/charge#0"}},
		"one refused, one charged":           {stripe: no, second: "adyen", undoes: []string{"charge#0"}},
		"both refused":                       {stripe: no, adyen: no, second: "adyen", permanent: true},
		"the older is settled by hand":       {second: "adyen", skip: []string{"a1/charge#0"}, undoes: []string{"charge#0"}},
		"the newer is settled by hand":       {second: "adyen", skip: []string{"charge#0"}, undoes: []string{"a1/charge#0"}},
		"both are settled by hand":           {second: "adyen", skip: []string{"a1/charge#0", "charge#0"}},
		"the flow gave the newer back":       {second: "adyen", refunds: "last", asks: []string{"a1/charge#0"}},
		"one action, both answered":          {second: "stripe", undoes: []string{"charge#0"}},
		"one action, given back by the flow": {second: "stripe", refunds: "last"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store, b := context.Background(), newStore(), &book{}
			stripe, adyen := act{name: "stripe", keyed: true, book: b, fail: c.stripe}, act{name: "adyen", keyed: true, book: b, fail: c.adyen}
			pay, attempt := sendsKey{stripe}, 1
			var heard error
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				out, err := workflow.Do(ctx, "charge", pay, in)
				if heard = err; err != nil {
					return "", err
				}
				if charge, _ := workflow.LastCall(ctx); c.refunds != "" && attempt == 2 {
					if _, err := workflow.Do(workflow.Compensating(ctx, charge), "refund", act{name: "refund", keyed: true}, out); err != nil {
						return "", err
					}
				}
				return workflow.Do(ctx, "ship", act{name: "ship", fail: func(string) error { return workflow.Permanent(errors.New("no carrier")) }}, in)
			})
			run := func(more ...workflow.InlineOption) {
				t.Helper()
				if _, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("o"))...); err == nil {
					t.Fatal("setting: the attempt did not fail")
				}
			}
			run()
			if attempt = 2; c.second == "adyen" {
				pay = sendsKey{adyen}
			}
			run(workflow.ResetFrom("charge#0"))
			v, err := store.View(ctx, "o")
			if err != nil || len(v.Past) != 1 {
				t.Fatalf("setting: %d older attempts, %v", len(v.Past), err)
			}
			was, is := v.Past[0].Records[0], v.Records[0]
			if was.Key != "charge#0" || is.Key != "charge#0" || was.Action != "stripe" || is.Action != c.second || was.Request != is.Request {
				t.Fatalf("setting: %s %s, then %s %s", was.Key, was.Action, is.Key, is.Action)
			}
			// a clear no gives the next attempt a new key, so only then the two keys differ
			if refused := was.Declined(); (v.Past[0].SentKey(was) == v.SentKey(is)) == refused {
				t.Fatalf("setting: keys %s and %s", v.Past[0].SentKey(was), v.SentKey(is))
			}
			if got := workflow.IsPermanent(heard); got != c.permanent {
				t.Errorf("the flow heard %v: IsPermanent %v, want %v", heard, got, c.permanent)
			}
			p, err := undo.Plan(ctx, store, "o", actions(t, stripe, adyen), undo.Skip(c.skip...))
			var nc *undo.NotCoveredError
			if err != nil && !errors.As(err, &nc) {
				t.Fatal(err)
			}
			var asks, undoes []string
			if nc != nil {
				asks = nc.Keys
			} else {
				for _, e := range p.Effects {
					undoes = append(undoes, e.Key)
				}
			}
			slices.Sort(asks)
			if !slices.Equal(asks, c.asks) || !slices.Equal(undoes, c.undoes) {
				t.Errorf("asks about %v and undoes %v; want %v and %v (%v)", asks, undoes, c.asks, c.undoes, err)
			}
		})
	}
}

// A charge was made by one action, then twice under the same key by another one, and the flow
// gave that back. It has one name in the plan that refuses for the first charge, and in the one
// that passes over it: a person compares the two.
func TestWhatWasGivenBackHasOneNameWithSkipAndWithout(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	stripe, adyen := act{name: "stripe", keyed: true, book: b}, act{name: "adyen", keyed: true, book: b}
	for attempt, pay := range []act{stripe, adyen, adyen} {
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			out, err := workflow.Do(ctx, "charge", sendsKey{pay}, in)
			if err != nil {
				return "", err
			}
			if charge, _ := workflow.LastCall(ctx); attempt == 2 {
				if _, err := workflow.Do(workflow.Compensating(ctx, charge), "refund", act{name: "refund", keyed: true}, out); err != nil {
					return "", err
				}
			}
			return "", errors.New("no carrier")
		})
		opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
		if attempt > 0 {
			opts = append(opts, workflow.ResetFrom("charge#0"))
		}
		if _, err := workflow.RunInline(ctx, fl, "o1", opts...); err == nil {
			t.Fatal("setting: the attempt did not fail")
		}
	}
	want := []undo.GivenBack{{Key: "charge#0", Action: "adyen", By: "refund#0"}}
	refused, err := undo.Plan(ctx, store, "o", actions(t, stripe, adyen))
	var open *undo.NotCoveredError
	if !errors.As(err, &open) || !slices.Equal(open.Keys, []string{"a1/charge#0"}) || !slices.Equal(refused.GivenBack, want) {
		t.Errorf("without Skip: given back %v, %v; want %v, and a question about the first charge", refused.GivenBack, err, want)
	}
	skipped, err := undo.Plan(ctx, store, "o", actions(t, stripe, adyen), undo.Skip("a1/charge#0"))
	if err != nil || !slices.Equal(skipped.GivenBack, want) {
		t.Errorf("with Skip: given back %v, %v; want %v", skipped.GivenBack, err, want)
	}
}

// The bank gives no answer, and says no when it is asked again under the same key: so it never
// charged. What another attempt charged after or before that is undone, and undo asks a person
// about nothing, whether that one went out with no key or by another action.
func TestANoSettlesAnOlderTryBesideAnotherCharge(t *testing.T) {
	b := &book{}
	lost := func(string) error { return errors.New("no answer") }
	no := func(string) error { return workflow.Permanent(errors.New("declined")) }
	bank := func(fail func(string) error) workflow.Action[string, string] {
		return sendsKey{act{name: "bank", keyed: true, book: b, fail: fail}}
	}
	for name, c := range map[string]struct {
		tries  []workflow.Action[string, string] // one for each attempt
		undoes string
	}{
		"then a charge with no key":      {[]workflow.Action[string, string]{bank(lost), bank(no), act{name: "bank", book: b}}, "charge#0"},
		"after a charge by another bank": {[]workflow.Action[string, string]{sendsKey{act{name: "other", keyed: true, book: b}}, bank(lost), bank(no)}, "a1/charge#0"},
		"nothing but the no":             {[]workflow.Action[string, string]{bank(lost), bank(no)}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store := context.Background(), newStore()
			for i, pay := range c.tries {
				fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					if _, err := workflow.Do(ctx, "charge", pay, in); err != nil {
						return "", err
					}
					return workflow.Do(ctx, "ship", act{name: "ship", fail: no}, in)
				})
				opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
				if i > 0 {
					opts = append(opts, workflow.ResetFrom("charge#0"))
				}
				if _, err := workflow.RunInline(ctx, fl, "o1", opts...); err == nil {
					t.Fatalf("setting: attempt %d did not fail", i+1)
				}
			}
			v, err := store.View(ctx, "o")
			if err != nil || len(v.Past) != len(c.tries)-1 {
				t.Fatalf("setting: %d older attempts, %v", len(v.Past), err)
			}
			p, err := undo.Plan(ctx, store, "o", actions(t, act{name: "bank", book: b}, act{name: "other", book: b}))
			var want []string
			if c.undoes != "" {
				want = []string{c.undoes}
			}
			if got := keysOf(p); err != nil || !slices.Equal(got, want) {
				t.Errorf("undoes %v (%v), want %v and no question", got, err, want)
			}
		})
	}
}
