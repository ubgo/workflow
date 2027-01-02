package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// unsent is an order that pays each item under one id. Attempt 2 comes to the items in another
// order, and never sends the one that is called A.
type unsent struct {
	isChild   bool // a child pays
	isRefused bool // the codec refuses A, and else its time is over
}

var unsentCalls = map[string]unsent{
	"a child whose time is over":            {isChild: true},
	"a Do whose time is over":               {},
	"a child whose input the codec refuses": {isChild: true, isRefused: true},
	"a Do whose input the codec refuses":    {isRefused: true},
}

// picky is a codec that refuses the input of one call for good while it is told to.
type picky struct {
	journal.Codec
	refuses *bool
}

func (picky) Name() string { return "picky" }

func (p picky) Marshal(ctx context.Context, info journal.CodecInfo, v any) ([]byte, error) {
	if *p.refuses && info.Payload == journal.PayloadInput {
		*p.refuses = false
		return nil, workflow.Permanent(errors.New("this input is refused"))
	}
	return p.Codec.Marshal(ctx, info, v)
}

// play runs one attempt for each list of items. With refund the flow gives back what an earlier
// attempt did of A, linked to the call that was not sent. It returns the store to read it with.
func (u unsent) play(t *testing.T, charge act, refund *act, attempts ...[]string) journal.InlineStore {
	t.Helper()
	ctx, attempt, refuses := context.Background(), 0, false
	store := journal.WithCodec(newStore(), picky{codec.JSON(), &refuses})
	child := workflow.Define("pay", func(ctx workflow.Ctx, item string) (string, error) {
		return workflow.Do(ctx, "charge", sendsKey{charge}, item)
	})
	pay := func(ctx workflow.Ctx, item string) error {
		isUnsent := attempt == 1 && item == "A"
		refuses = isUnsent && u.isRefused
		isLate := isUnsent && !u.isRefused
		var err error
		switch {
		case u.isChild && isLate:
			_, err = workflow.Call(ctx, "pay", child, item, workflow.Timeout(-1))
		case u.isChild:
			_, err = workflow.Call(ctx, "pay", child, item)
		case isLate:
			_, err = workflow.Do(ctx, "pay", sendsKey{charge}, item, workflow.Timeout(-1))
		default:
			_, err = workflow.Do(ctx, "pay", sendsKey{charge}, item)
		}
		if isUnsent != (err != nil) || isUnsent && !strings.Contains(err.Error(), "an earlier attempt did it") {
			t.Fatalf("setting: attempt %d hears of %s: %v", attempt+1, item, err)
		}
		return err
	}
	fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		for _, item := range attempts[attempt] {
			if err := pay(ctx, item); err == nil || refund == nil {
				continue
			}
			call, _ := workflow.LastCall(ctx)
			if _, err := workflow.Do(workflow.Compensating(ctx, call), "refund", sendsKey{*refund}, item); err != nil {
				return "", err
			}
		}
		return "", errors.New("no courier")
	})
	for i := range attempts {
		attempt = i
		opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
		if i > 0 {
			opts = append(opts, workflow.ResetFrom("pay#0"))
		}
		_, err := workflow.RunInline(ctx, fl, "o1", opts...)
		if v, verr := store.View(ctx, "o"); err == nil || verr != nil || v.Attempt != i+1 || v.Status != journal.RunFailed {
			t.Fatalf("setting: attempt %d runs and fails: %s, %v, %v", i+1, v.Status, err, verr)
		}
	}
	return store
}

// The flow hears that an earlier attempt paid A, gives that back and links the refund to the call
// that was never sent. Undo may ask a person about A, and never gives A back once more by
// itself, nor asks about an item that is clear: wherever attempt 2 came to A. An item that was at the
// place of the unsent call before, and that attempt 2 had not come to yet, is not clear: the flow
// heard of it too.
func TestARefundForACallThatWasNeverSentIsOfWhatItAskedFor(t *testing.T) {
	for how, u := range unsentCalls {
		const heardOfBoth = "before an item that came before"
		for name, attempts := range map[string][][]string{
			"at the same place":             {{"A"}, {"A"}},
			"after an item that is new":     {{"A"}, {"C", "A"}},
			"after an item that came after": {{"A", "B"}, {"B", "A"}},
			heardOfBoth:                     {{"B", "A"}, {"A", "B"}},
		} {
			t.Run(how+"/"+name, func(t *testing.T) {
				b, back := &book{}, []string{}
				charge := act{name: "charge", keyed: true, book: b}
				store := u.play(t, charge, &act{name: "refund", keyed: true, fail: func(item string) error { back = append(back, item); return nil }}, attempts...)
				if !slices.Equal(back, []string{"A"}) {
					t.Fatalf("setting: the flow gave back %v, want A once", back)
				}
				ctx, acts := context.Background(), actions(t, charge)
				_, err := undo.Run(ctx, store, "o", acts)
				var asks *undo.NotCoveredError
				if errors.As(err, &asks) { // a person looks at what it names, and leaves that out
					if len(asks.Keys) != 1 && name != heardOfBoth {
						t.Errorf("undo asks about %q, want A alone: %v", asks.Keys, err)
					}
					_, err = undo.Run(ctx, store, "o", acts, undo.Skip(asks.Keys...))
				}
				if err != nil {
					t.Fatal(err)
				}
				gaveBack := func(item string) bool {
					return slices.ContainsFunc(b.list(), func(s string) bool { return strings.HasPrefix(s, "charge:"+item+"=") })
				}
				if gaveBack("A") {
					t.Errorf("the flow gave A back, and undo did it once more: %v; it had asked: %v", b.list(), asks)
				}
				for _, item := range slices.Concat(attempts...) {
					if item != "A" && !gaveBack(item) && (asks == nil || name != heardOfBoth) {
						t.Errorf("%s was paid and stands, and undo did not give it back: %v; it had asked: %v", item, b.list(), asks)
					}
				}
			})
		}
	}
}

// NextKey with the place of the call that was never sent is a new key for what that call asked
// for, never for what an older attempt had at that place, and never refused as a key that nobody used.
func TestANewKeyForACallThatWasNeverSentIsForWhatItAskedFor(t *testing.T) {
	for how, u := range unsentCalls {
		for name, attempts := range map[string][][]string{
			"after an item that came after": {{"A", "B"}, {"B", "A"}},
			"after an item that is new":     {{"A"}, {"C", "A"}},
		} {
			t.Run(how+"/"+name, func(t *testing.T) {
				paid := map[string]map[string]bool{} // by item: the keys that the provider saw
				charge := act{name: "charge", keyed: true, book: &book{}}
				store := u.play(t, charge, nil, attempts...)
				ctx := context.Background()
				read := func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }
				v, err := read("o")
				if err != nil {
					t.Fatal(err)
				}
				for _, s := range v.Past {
					for i, item := range attempts[0] { // the place of each item in attempt 1
						key := []string{"pay#0", "pay#1"}[i]
						of := paid[item]
						if of == nil {
							of = map[string]bool{}
							paid[item] = of
						}
						for _, l := range s.Children {
							of[l.Identity] = of[l.Identity] || l.Record == key
						}
						for _, r := range s.Records {
							of[r.Request] = of[r.Request] || !u.isChild && r.Key == key
						}
					}
				}
				plan, err := journal.PlanReset(v, journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#1"}}, read)
				if err != nil {
					t.Fatalf("pay#1 of this attempt is A, which was paid, and its new key is refused: %v", err)
				}
				isOf := func(item string) bool {
					return slices.ContainsFunc(plan.Raises, func(raised string) bool { return paid[item][raised] })
				}
				if !isOf("A") || isOf("B") {
					t.Errorf("pay#1 of this attempt is A, and the new key is for A %v, for B %v: raises %q, notes %q", isOf("A"), isOf("B"), plan.Raises, plan.Notes)
				}
			})
		}
	}
}
