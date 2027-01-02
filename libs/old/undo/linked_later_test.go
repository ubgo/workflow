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

// A refund was made by code that forgot the link to its charge. The code is mended, and an
// operator resets the run from the refund: it is sent again under the same key by the same
// action, now with the link, so the provider repeats its answer and there is one refund. It
// is a compensation, as a child in its place is (TestAChildLinkedAfterAResetIsACompensation):
// undo neither asks about it nor undoes it, and no way on names it as work that stands.
func TestADoLinkedAfterAResetIsACompensation(t *testing.T) {
	for name, undoable := range map[string]bool{"the refund has no undo": false, "the refund has an undo": true} {
		t.Run(name, func(t *testing.T) {
			ctx, linked, sent := context.Background(), false, 0
			charge, refund := act{name: "charge", keyed: true, book: &book{}}, act{name: "refund", keyed: true, runs: &sent, book: &book{}}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
					return "", err
				}
				if linked {
					paid, _ := workflow.LastCall(ctx)
					ctx = workflow.Compensating(ctx, paid)
				}
				if _, err := workflow.Do(ctx, "refund", refund, in); err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("no courier goes there"))
			})
			store := newStore()
			if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
				t.Fatal("setting: the order did not fail")
			}
			operatorReset(t, store, "o", journal.ResetRequest{From: "refund#0"})
			linked = true
			_, failed := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
			v, err := store.View(ctx, "o")
			if failed == nil || err != nil || sent != 2 {
				t.Fatalf("setting: %v, %v, the refund was sent %d times", failed, err, sent)
			}
			find := func(rs []journal.Record) (out journal.Record) {
				for _, r := range rs {
					if r.Key == "refund#0" {
						out = r
					}
				}
				return out
			}
			if len(v.Past) != 1 {
				t.Fatalf("setting: %d older attempts", len(v.Past))
			}
			was, is := find(v.Past[0].Records), find(v.Records)
			if was.Compensates != "" || is.Compensates != "charge#0" || was.Request == "" || was.Request != is.Request || was.Status != journal.StatusDone || is.Status != journal.StatusDone {
				t.Fatalf("setting: the refund was %+v and is %+v", was, is)
			}

			if !workflow.IsPermanent(failed) { // the run itself says that nothing is left
				t.Errorf("the order's error is %q, want one that says that nothing is left", failed)
			}
			does := actions(t, charge)
			if undoable {
				does = actions(t, charge, refund)
			}
			plan, err := undo.Plan(ctx, store, "o", does)
			if got := asksAbout(t, err); len(got) > 0 || len(plan.Effects) > 0 {
				t.Errorf("would undo %v and asks about %v; want neither: the refund is a refund, and the charge was given back", keysOf(plan), got)
			}
			if _, err := undo.Plan(ctx, store, "o", does, undo.Skip("a1/refund#0")); err != nil {
				t.Errorf("Skip of the older refund, as somebody had to name it before: %v", err)
			}
			if _, err := undo.Run(ctx, store, "o", does); err != nil {
				t.Errorf("undo.Run: %v", err)
			}
			if got := slices.Concat(charge.book.list(), refund.book.list()); len(got) > 0 {
				t.Errorf("undid %q: undoing the refund takes the money again", got)
			}
			_, err = journal.PlanReset(v, journal.ResetRequest{From: "charge#0"}, func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) })
			var fwd *journal.ForwardError
			if !errors.As(err, &fwd) {
				t.Fatalf("a reset from the charge: %v, want a refusal", err)
			}
			for _, e := range fwd.Effects {
				if e.Key == "refund#0" {
					t.Errorf("the refusal lists the refund as work of the run, state %v: %v", e.State, err)
				}
			}
		})
	}
}

// The mirror image: the refund went out with its link and nobody heard what became of it. An
// operator resets the run from it, and code that has forgotten the link meanwhile sends it
// again under the same key. It is the same refund, and done now. undo asks about the charge,
// since the try that names it had no answer, and never takes the refund for work: undoing it
// would take the money again.
func TestADoThatLostItsLinkAfterAResetIsACompensation(t *testing.T) {
	ctx, linked, sent := context.Background(), true, 0
	charge, refund := act{name: "charge", keyed: true, book: &book{}}, act{name: "refund", keyed: true, runs: &sent, book: &book{}}
	refund.fail = func(string) error {
		if linked {
			return errors.New("no answer to the refund")
		}
		return nil
	}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		if linked {
			paid, _ := workflow.LastCall(ctx)
			ctx = workflow.Compensating(ctx, paid)
		}
		if _, err := workflow.Do(ctx, "refund", refund, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1})); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	operatorReset(t, store, "o", journal.ResetRequest{From: "refund#0"})
	linked = false
	_, failed := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
	v, err := store.View(ctx, "o")
	if failed == nil || err != nil || sent != 2 || len(v.Past) != 1 {
		t.Fatalf("setting: %v, %v, the refund was sent %d times in %d older attempts", failed, err, sent, len(v.Past))
	}
	was, is := v.Past[0].Records, v.Records
	if w, n := was[len(was)-1], is[len(is)-1]; w.Compensates != "charge#0" || !w.Unknown() || n.Compensates != "" || n.Status != journal.StatusDone || w.Request != n.Request {
		t.Fatalf("setting: the refund was %+v and is %+v", w, n)
	}

	does := actions(t, charge, refund)
	plan, err := undo.Plan(ctx, store, "o", does)
	if got := asksAbout(t, err); !slices.Equal(got, []string{"charge#0"}) || len(plan.Effects) > 0 {
		t.Errorf("would undo %v and asks about %v; want one question, about the charge", keysOf(plan), got)
	}
	if _, err := undo.Run(ctx, store, "o", does, undo.Skip("charge#0")); err != nil {
		t.Errorf("undo.Run, once somebody looked at the charge: %v", err)
	}
	if got := slices.Concat(charge.book.list(), refund.book.list()); len(got) > 0 {
		t.Errorf("undid %q: undoing the refund takes the money again", got)
	}
}

// The first refund, sent without its link, got no answer. The second one has the link, and got
// a clear no: under one key and from one action that is the answer for both, so nothing was
// given back twice and nobody has to look at the first. A no that answers no key, or another
// action, says nothing of it.
func TestANoToTheLinkedRefundSettlesTheOlderTry(t *testing.T) {
	for name, c := range map[string]struct {
		no   func(r *journal.Record)
		asks bool
	}{
		"one key and one action": {func(*journal.Record) {}, false},
		"another action":         {func(r *journal.Record) { r.Action = "credit" }, true},
		"it never read the key":  {func(r *journal.Record) { r.KeyUse = journal.KeyUnread }, true},
		"no answer either":       {func(r *journal.Record) { r.Definite, r.KeyUse = false, journal.KeyOpen }, false}, // the charge is asked about instead
	} {
		order := ended("order", did("order", "charge", "done", 1), giveBack("order", "charge", "no", 4))
		order.Attempt = 2
		newer := &order.Records[1]
		newer.Attempt = 2
		older := *newer
		older.Compensates, older.Definite, older.Attempt, older.Seq = "", false, 1, 2
		older.KeyUse = journal.KeyOpen // as the engine saves a try that got no answer
		c.no(newer)
		order.Past = []journal.Stretch{{Instance: "order", Generation: 1, Attempt: 1, Called: true, Records: []journal.Record{older}}}
		store := views{runs: map[journal.RunID]journal.View{"order": order}}
		p, err := undo.Plan(t.Context(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
		got := asksAbout(t, err)
		if asked := slices.Contains(got, "a1/refund-charge#0"); asked != c.asks {
			t.Errorf("%s: undo asks about %v, and about the older refund %v, want %v", name, got, asked, c.asks)
		}
		if name == "one key and one action" && !slices.Equal(keysOf(p), []string{"charge#0"}) {
			t.Errorf("%s: would undo %v, want the charge, which nobody gave back", name, keysOf(p))
		}
		if name == "no answer either" && !slices.Contains(got, "charge#0") {
			t.Errorf("%s: undo asks about %v, want the charge", name, got)
		}
	}
}

// An older refund without a link is one refund with the newer one that has it only when one
// action sent both under one key. Any other may be a second refund, and stays in the plan.
func TestAnOlderCallIsACompensationOnlyByKeyAndAction(t *testing.T) {
	for name, c := range map[string]struct {
		older  func(r *journal.Record)
		status string // of the newer one
		asks   bool
	}{
		"one key and one action":          {func(*journal.Record) {}, "done", false},
		"another action":                  {func(r *journal.Record) { r.Action = "credit" }, "done", true},
		"another input":                   {func(r *journal.Record) { r.Request += "-other" }, "done", true},
		"the newer one was refused":       {func(*journal.Record) {}, "no", true},
		"no key":                          {func(r *journal.Record) { r.Keyed = false }, "done", true},
		"another call that never had one": {func(r *journal.Record) { r.Key, r.Request = "fee#0", "order/fee" }, "done", true},
	} {
		order := ended("order", did("order", "charge", "done", 1), giveBack("order", "charge", c.status, 4))
		order.Attempt = 2
		newer := order.Records[1]
		older := newer
		older.Compensates, older.Status, older.Definite, older.Attempt, older.Seq = "", journal.StatusDone, true, 1, 2
		c.older(&older)
		order.Past = []journal.Stretch{{Instance: "order", Generation: 1, Attempt: 1, Called: true, Records: []journal.Record{older}}}
		_, err := undo.Plan(t.Context(), views{runs: map[journal.RunID]journal.View{"order": order}}, "order", nil)
		asked := slices.ContainsFunc(asksAbout(t, err), func(k string) bool { return k == "a1/"+older.Key })
		if asked != c.asks {
			t.Errorf("%s: undo asks about the older call %v, want %v (%v)", name, asked, c.asks, err)
		}
	}
}
