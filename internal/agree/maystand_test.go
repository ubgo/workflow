package agree_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
)

// An order called a parcel in each of two attempts, and its supplier charged the card and a fee each time.
// A name of the list leads through the runs, and what it does not lead to is missed at any depth and attempt.
func TestAMissBelowAChildIsHeard(t *testing.T) {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	isAgain := false
	supplier := workflow.Define("supplier", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "card", act("card"), in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "fee", act("fee"), in)
	})
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Call(ctx, "supplier", supplier, in)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		name := "first"
		if isAgain {
			name = "second"
		}
		if _, err := workflow.Call(ctx, "parcel", parcel, name); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
	_, first := workflow.RunInline(ctx, order, "o1", opts...)
	isAgain = true
	_, second := workflow.RunInline(ctx, order, "o1", append(opts, workflow.ResetFrom("parcel#0"), workflow.NextKey("parcel#0"))...)
	if v, err := store.View(ctx, "o"); first == nil || second == nil || err != nil || v.Attempt != 2 || len(v.Past) != 1 {
		t.Fatalf("setting: %v, %v, attempt %d, %v", first, second, v.Attempt, err)
	}
	if got := kinds(ctx, t, store); len(got) > 0 {
		t.Errorf("the error is as the library wrote it, and the check says %q: %v", got, second)
	}
	const older = ", parcel#0 of attempt 1"
	for list, want := range map[string][]string{
		"parcel#0" + older:            nil,
		"parcel#0/supplier#0" + older: nil,
		"parcel#0/supplier#0/card#0, parcel#0/supplier#0/fee#0" + older: nil,
		"parcel#0/supplier#0/card#0" + older:                            {leavesOut},
		"parcel#0/supplier#0/card#0" + older + " and 1 more":            nil,
		"parcel#0 and 1 more":                                           {leavesOut}, // the card and the fee of attempt 1
		"parcel#0 and 2 more":                                           nil,
		"parcel#0":                                                      {leavesOut},
		"parcel#0 of attempt 1":                                         {leavesOut},
		"parcel#0/supplier#0/tip#0, parcel#0" + older:                   {namesNone},
		"parcel#0, parcel#0 of attempt 3":                               {namesNone, leavesOut},
	} {
		if got := kinds(ctx, t, liar{store, journal.CodePartial, list}); !slices.Equal(got, want) {
			t.Errorf("of the list %q the check says %q, want %q", list, got, want)
		}
	}
}

// An order called two parcels that gave their charges back. The second one still works as the order fails,
// or is gone: what works may pay in a minute, so the error has to list it, and may not be permanent.
func TestARunThatStillWorksIsNoneToHide(t *testing.T) {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", act("charge"), in); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		return workflow.Do(workflow.Compensating(ctx, paid), "refund", act("refund"), in)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		for _, name := range []string{"first", "second"} {
			if _, err := workflow.Call(ctx, name, parcel, name); err != nil {
				return "", err
			}
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	if _, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); failed == nil {
		t.Fatal("setting: the order ended done")
	}
	v, err := store.View(ctx, "o")
	if err != nil || len(v.Children) != 2 {
		t.Fatalf("setting: the order has the children %v (%v), want two", v.Children, err)
	}
	second := v.Children[slices.IndexFunc(v.Children, func(l journal.ChildLink) bool { return l.Record == "second#0" })].Run
	for _, c := range []struct {
		isGone     bool
		code, list string
		want       []string
	}{
		{false, "permanent", "", []string{forGood}},
		{false, journal.CodePartial, "first#0", []string{leavesOut}},
		{false, journal.CodePartial, "second#0", nil},
		{true, "permanent", "", nil},
		{true, journal.CodePartial, "second#0", nil},
	} {
		if got := kindsOf(ctx, t, liar{otherRun{store, second, c.isGone}, c.code, c.list}, agree.AskedOpen); !slices.Equal(got, c.want) {
			t.Errorf("gone %v, %s, the list %q: the check says %q, want %q", c.isGone, c.code, c.list, got, c.want)
		}
	}
}

// otherRun is a store in which one run still works, or is gone.
type otherRun struct {
	journal.InlineStore
	run    journal.RunID
	isGone bool
}

func (s otherRun) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	if run == s.run && s.isGone {
		return journal.View{}, journal.ErrNotFound
	}
	v, err := s.InlineStore.View(ctx, run)
	if run == s.run {
		v.Status = journal.RunRunning
	}
	return v, err
}

// A parcel was started again alone and charged. When the order had failed before that, no error can know
// it, and the check counts it. When the order failed after it, the error has to list the parcel.
func TestOnlyWhatCameAfterTheErrorIsExcused(t *testing.T) {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", act("charge"), in)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "parcel", parcel, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	if _, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); failed == nil {
		t.Fatal("setting: the order ended done")
	}
	after := liar{wentOn{store, time.Hour, 2 * time.Hour}, "permanent", ""}
	if got := kindsOf(ctx, t, after, agree.ErrorLater); len(got) > 0 {
		t.Errorf("the parcel went on after the error, and the check says %q", got)
	}
	before := liar{wentOn{store, time.Hour, -time.Hour}, "permanent", ""}
	if got := kinds(ctx, t, before); !slices.Equal(got, []string{forGood}) {
		t.Errorf("the parcel went on before the error, and the check says %q, want %q", got, forGood)
	}
}

// wentOn is a store in which each child had an attempt that ended so long after the last one, and the order
// failed so long before the end of that, or after it when it is negative.
type wentOn struct {
	journal.InlineStore
	later, before time.Duration
}

func (w wentOn) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := w.InlineStore.View(ctx, run)
	if err != nil {
		return v, err
	}
	if run == "o" {
		v.LastPass = v.LastPass.Add(w.later - w.before)
		return v, nil
	}
	v.Ended = v.Ended.Add(w.later)
	v.LastPass = v.Ended
	v.Attempts = append(slices.Clone(v.Attempts), journal.AttemptEnd{Ended: v.Ended})
	return v, nil
}
