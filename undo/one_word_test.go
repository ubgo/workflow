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

// pay charges, no parcel goes out, and the bank refuses pay's own refund. The order starts pay
// again: the same charge gets no answer, and the order gives pay#0 back. Nobody can say whether
// that was for the charge: undo asks, and the order's error names it. The refusal of a reset, by
// which a person decides on a new order, must not say that it was given back.
func TestARefusedResetSaysOfAChargeWhatUndoSays(t *testing.T) {
	ctx, store, attempt := context.Background(), newStore(), 1
	charge := sendsKey{act{name: "charge", keyed: true, fail: func(string) error {
		if attempt == 2 {
			return errors.New("no answer")
		}
		return nil
	}}}
	no := func(why string) func(string) error {
		return func(string) error { return workflow.Permanent(errors.New(why)) }
	}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		_, err := workflow.Do(ctx, "ship", sendsKey{act{name: "ship", keyed: true, fail: no("no courier")}}, in)
		_, _ = workflow.Do(workflow.Compensating(ctx, paid), "own-refund", sendsKey{act{name: "refund", keyed: true, fail: no("too late")}}, in)
		return "", err
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "pay", pay, in)
		if err == nil || attempt == 1 {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", act{name: "refund", keyed: true}, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no parcel"))
	})
	run := func() error {
		_, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
		return err
	}
	if err := run(); err == nil {
		t.Fatal("setting: attempt 1 did not fail")
	}
	operatorReset(t, store, "o", journal.ResetRequest{From: "pay#0"})
	attempt = 2
	failed := run()
	v, err := store.View(ctx, "o")
	if failed == nil || err != nil || len(v.Children) != 1 {
		t.Fatalf("setting: %v, %v, %d children", failed, err, len(v.Children))
	}
	kid, err := store.View(ctx, v.Children[0].Run)
	if err != nil || len(kid.Past) != 1 || len(kid.Records) != 1 || !kid.Records[0].Unknown() || kid.Past[0].Records[0].Status != journal.StatusDone {
		t.Fatalf("setting: the child is %+v (%v)", kid, err)
	}
	if !strings.Contains(failed.Error(), "not given back: pay#0/charge#0") {
		t.Errorf("the order says %v, want it to name the charge", failed)
	}
	_, err = undo.Plan(ctx, store, "o", actions(t, act{name: "charge", keyed: true, book: &book{}}))
	if got := asksAbout(t, err); !slices.Equal(got, []string{"pay#0/a1/charge#0"}) {
		t.Errorf("undo asks about %v (%v), want the charge", got, err)
	}

	_, err = journal.PlanReset(v, journal.ResetRequest{From: "pay#0"}, func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) })
	var forward *journal.ForwardError
	if !errors.As(err, &forward) {
		t.Fatalf("setting: the reset is not refused: %v", err)
	}
	said := journal.EffectState("nothing")
	for _, e := range forward.Effects {
		if e.Key == "charge#0" {
			said = e.State
		}
	}
	if said != journal.EffectMayBeGivenBack {
		t.Errorf("the refusal says that the charge is %q, want %q: %v", said, journal.EffectMayBeGivenBack, err)
	}
}

// The same one level deeper: the order calls pay, pay calls bank, and bank charges. In attempt 1
// the refund that pay made of bank was refused. In attempt 2 the charge got no answer, and the
// order gave pay#0 back. The order's error is not sure of what bank did, so undo is not either.
func TestADoubtAboutAnOlderCallOfAChildIsADoubtAboutTheChild(t *testing.T) {
	ctx, store, attempt := context.Background(), newStore(), 1
	charge := sendsKey{act{name: "charge", keyed: true, fail: func(string) error {
		if attempt == 2 {
			return errors.New("no answer")
		}
		return nil
	}}}
	no := sendsKey{act{name: "no", keyed: true, fail: func(string) error { return workflow.Permanent(errors.New("no")) }}}
	bank := workflow.Define("bank", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "bank", bank, in); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		_, err := workflow.Do(ctx, "ship", no, in)
		_, _ = workflow.Do(workflow.Compensating(ctx, paid), "own-refund", no, in)
		return "", err
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "pay", pay, in)
		if err == nil || attempt == 1 {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", act{name: "refund", keyed: true}, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no parcel"))
	})
	run := func() error {
		_, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
		return err
	}
	if err := run(); err == nil {
		t.Fatal("setting: attempt 1 did not fail")
	}
	operatorReset(t, store, "o", journal.ResetRequest{From: "pay#0"})
	attempt = 2
	failed := run()
	if failed == nil || !strings.Contains(failed.Error(), "not given back: pay#0/bank#0") {
		t.Fatalf("setting: the order says %v, want it to name what bank did", failed)
	}
	words := map[journal.Undone]int{}
	err := journal.Standings(func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }, "o", func(s journal.Standing) error {
		if s.Record.Key == "charge#0" {
			words[s.Word]++
		}
		return nil
	})
	if err != nil || len(words) != 1 || words[journal.UndoneUnknown] == 0 {
		t.Errorf("the words of the charge are %v (%v), want only %q", words, err, journal.UndoneUnknown)
	}
	_, err = undo.Plan(ctx, store, "o", actions(t, act{name: "charge", keyed: true, book: &book{}}))
	if got := asksAbout(t, err); len(got) != 1 || !strings.HasSuffix(got[0], "charge#0") {
		t.Errorf("undo asks about %v (%v), want the charge", got, err)
	}
}
