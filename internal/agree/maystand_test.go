package agree_test

import (
	"context"
	"errors"
	"fmt"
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

// A child that had left nothing was started again alone, and pays. Only when the first such restart came
// after the error of the order was written can the error not know of it.
func TestOnlyWhatCameAfterTheErrorIsExcused(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		leaves   bool // the child paid before the order failed too
		restarts []time.Duration
		pays     time.Duration
		isLater  bool
	}{
		"after the error":                        {restarts: []time.Duration{time.Hour}, pays: time.Hour + 1, isLater: true},
		"twice after the error":                  {restarts: []time.Duration{time.Hour, 2 * time.Hour}, pays: 2*time.Hour + 1, isLater: true},
		"before the error":                       {restarts: []time.Duration{-time.Hour}, pays: 1 - time.Hour},
		"before the error, and after it":         {restarts: []time.Duration{-time.Hour, time.Hour}, pays: time.Hour + 1},
		"after the error, and it paid before it": {restarts: []time.Duration{time.Hour}, pays: 1 - time.Hour},
		"nobody said that it was":                {pays: time.Hour},
		"it had paid, and the order heard it":    {leaves: true, restarts: []time.Duration{time.Hour}, pays: time.Hour + 1},
	} {
		t.Run(name, func(t *testing.T) {
			store := journal.NewMemoryJournal()
			parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
				if !c.leaves {
					return "", nil
				}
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
			went, want := liar{wentOn{store, 24 * time.Hour, c.restarts, c.pays}, "permanent", ""}, forGood
			if c.leaves { // its list has the old charge, so it hides the new one alone
				went.code, went.left, want = "partial", "parcel#0/charge#0", leavesOut
			}
			if c.isLater {
				if got := kindsOf(ctx, t, went, agree.ErrorLater); len(got) > 0 {
					t.Errorf("no error can know of it, and the check says %q", got)
				}
				return
			}
			if got := kinds(ctx, t, went); !slices.Equal(got, []string{want}) {
				t.Errorf("the check says %q, want %q", got, want)
			}
		})
	}
}

// wentOn is a store in which the child of the order paid so long after the order failed. The page of the
// order has a line for each restart of it, so long after that. The order had a day before it failed.
type wentOn struct {
	journal.InlineStore
	day      time.Duration
	restarts []time.Duration
	pays     time.Duration
}

func (w wentOn) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := w.InlineStore.View(ctx, run)
	if err != nil {
		return v, err
	}
	if run == "o" {
		v.LastPass = v.LastPass.Add(w.day)
		for _, at := range w.restarts {
			line := fmt.Sprintf("{\"msg\":\"run %s, below this one, was started again alone: what this run heard of it may not hold any more\"}", v.Children[0].Run)
			v.Page = append(slices.Clone(v.Page), journal.Record{Kind: journal.KindEvent, Ended: v.LastPass.Add(at), Output: []byte(line)})
		}
		return v, nil
	}
	up, err := w.InlineStore.View(ctx, "o")
	at := up.LastPass.Add(w.day + w.pays)
	v.LastPass, v.Ended = at, at
	v.Records = append(slices.Clone(v.Records), journal.Record{
		Key: "again#0", Kind: journal.KindDo, Action: "charge", Status: journal.StatusDone, Attempt: v.Attempt, Seq: 1000,
		Started: at, Ended: at, Request: "again", Keyed: true,
	})
	return v, err
}
