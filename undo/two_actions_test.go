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

// TestARefundAtTwoActions: a refund got no answer, and after a reset another action was
// asked for it under the same key and refused. That no is no answer of the first one, so the
// charge may have been given back: undo asks, and does not pay once more.
func TestARefundAtTwoActions(t *testing.T) {
	ctx, store, b := context.Background(), newStore(), &book{}
	charge := act{name: "charge", keyed: true, book: b}
	refund := sendsKey{act{name: "refund", keyed: true, fail: func(string) error { return errors.New("no answer") }}}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "charge", charge, in)
		if err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		return workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, out)
	})
	run := func(more ...workflow.InlineOption) {
		t.Helper()
		if _, err := workflow.RunInline(ctx, fl, "o1", append(more, workflow.Store(store), workflow.RunIDOf("o"))...); err == nil {
			t.Fatal("setting: the attempt did not fail")
		}
	}
	run()
	refund = sendsKey{act{name: "refund-two", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("no such charge")) }}}
	run(workflow.ResetFrom("refund#0"))
	v, err := store.View(ctx, "o")
	if i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == "refund#0" }); err != nil || i < 0 || v.Records[i].Action != "refund-two" || !v.Records[i].Declined() {
		t.Fatalf("setting: %+v, %v", v.Records, err)
	}
	var nc *undo.NotCoveredError
	if _, err := undo.Plan(ctx, store, "o", actions(t, charge)); !errors.As(err, &nc) || !slices.Equal(nc.Keys, []string{"charge#0"}) {
		t.Errorf("undo says %v, want it to ask about charge#0", err)
	}
}
