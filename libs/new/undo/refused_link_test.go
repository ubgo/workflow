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

// A refund is sent once in each attempt, by code that links it to the charge or has forgotten
// the link, and the bank pays, says no, or gives no answer. The link of a refund that gave
// nothing back says nothing of one that did: that one is work for undo, so undo asks a person.
// It never gives the charge back a second time unasked, whether a Do or a child sends the refund.
func TestALinkCountsOnlyWhereTheRefundMayHaveWorked(t *testing.T) {
	type try struct {
		linked bool
		bank   string // "pays", "no", "no answer"
	}
	for name, c := range map[string]struct {
		tries    []try
		do, call []string // what undo asks about when a Do sends the refund, and when a child does
	}{
		"refused with the link, then paid without": {[]try{{true, "no"}, {false, "pays"}}, []string{"back#0"}, []string{"back#0/bank#0"}},
		"no answer and refused with the link, then paid without": {[]try{{true, "no answer"}, {true, "no"}, {false, "pays"}},
			[]string{"back#0"}, []string{"back#0/bank#0"}},
		"no answer with the link, refused and paid without": {[]try{{true, "no answer"}, {false, "no"}, {false, "pays"}},
			[]string{"back#0"}, []string{"back#0/bank#0"}},
		"paid without the link, then no answer and refused with it": {[]try{{false, "pays"}, {true, "no answer"}, {true, "no"}},
			[]string{"a1/back#0", "charge#0"}, []string{"charge#0"}},
		"paid without the link, then refused with it": {[]try{{false, "pays"}, {true, "no"}}, []string{"a1/back#0", "charge#0"}, []string{"charge#0"}},
		"no answer with the link, then paid without":  {[]try{{true, "no answer"}, {false, "pays"}}, []string{"charge#0"}, []string{"charge#0"}},
	} {
		for by, asks := range map[string][]string{"a Do": c.do, "a Call": c.call} {
			t.Run(name+"/"+by, func(t *testing.T) {
				ctx, store, now, paidBack := context.Background(), newStore(), try{}, 0
				charge := act{name: "charge", keyed: true, book: &book{}}
				bank := sendsKey{act{name: "bank", keyed: true, fail: func(string) error {
					switch now.bank {
					case "no":
						return workflow.Permanent(errors.New("not today"))
					case "no answer":
						return errors.New("no answer")
					}
					paidBack++
					return nil
				}}}
				back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "bank", bank, in) })
				fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
						return "", err
					}
					if now.linked {
						paid, _ := workflow.LastCall(ctx)
						ctx = workflow.Compensating(ctx, paid)
					}
					var err error
					if by == "a Do" {
						_, err = workflow.Do(ctx, "back", bank, in)
					} else {
						_, err = workflow.Call(ctx, "back", back, in)
					}
					if err != nil {
						return "", err
					}
					return "", workflow.Permanent(errors.New("no courier goes there"))
				})
				var failed error
				for i, x := range c.tries {
					if i > 0 {
						operatorReset(t, store, "o", journal.ResetRequest{From: "back#0"})
					}
					now = x
					if _, failed = workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); failed == nil {
						t.Fatalf("setting: attempt %d did not fail", i+1)
					}
				}
				v, err := store.View(ctx, "o")
				if err != nil || paidBack != 1 || len(v.Past) != len(c.tries)-1 {
					t.Fatalf("setting: %v, paid back %d times, %d older attempts", err, paidBack, len(v.Past))
				}
				for i, x := range c.tries {
					recs := v.Records
					if i < len(v.Past) {
						recs = v.Past[i].Records
					}
					at := slices.IndexFunc(recs, func(r journal.Record) bool { return r.Key == "back#0" })
					if at < 0 || (recs[at].Compensates == "charge#0") != x.linked || (recs[at].Status == journal.StatusDone) != (x.bank == "pays") {
						t.Fatalf("setting: attempt %d has %+v, want %+v", i+1, recs, x)
					}
				}

				_, err = undo.Run(ctx, store, "o", actions(t, charge))
				if got := asksAbout(t, err); !slices.Equal(got, asks) {
					t.Errorf("asks about %v, want %v (the order says: %v)", got, asks, failed)
				}
				if got := charge.book.list(); len(got) > 0 {
					t.Errorf("the flow gave the charge back, and undo did it once more: %q", got)
				}
			})
		}
	}
}
