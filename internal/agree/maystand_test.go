package agree_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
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
		"parcel#0 and 1 more":                                           nil,                    // it counts calls: the other one has a card and a fee below it
		"parcel#0/supplier#0/tip#0 and 1 more":                          {namesNone, leavesOut}, // they are two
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
// after the error of the order was written can the error not know of it. The clock of the store is an hour
// behind that of the host: the numbers of what the order saved say what came first.
func TestOnlyWhatCameAfterTheErrorIsExcused(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		leaves        bool  // the child had paid, and the order heard that
		before, after int   // how many restarts there were before the order failed, and after that
		says          bool  // the words of a restart were added to the error
		seen          int64 // what the order had saved when somebody saw its end, 0 when nobody did
		resumed       bool  // the order went on since, and failed again in the same attempt
		spawned       bool  // the child is the item of a Spawn
		lateEnd       bool  // the end of that came after all that the order did
		isLater       bool
	}{
		"after the error":                                              {after: 1, says: true, isLater: true},
		"after the error, as somebody saw":                             {after: 1, seen: 500, isLater: true},
		"twice after the error, as somebody saw":                       {after: 2, seen: 500, isLater: true},
		"twice, and the error says it only of the last":                {after: 2, says: true},
		"while the order slept":                                        {after: 1},
		"while the order slept, and after the error, as seen":          {after: 2, seen: 1000, says: true},
		"before the error":                                             {before: 1},
		"before the error, and after it":                               {before: 1, after: 1, says: true},
		"before the error, and after it, as somebody saw":              {before: 1, after: 1, says: true, seen: 500},
		"before a second error of the attempt, and the first was seen": {after: 1, seen: 500, resumed: true},
		"after the error, an item of a Spawn":                          {spawned: true, after: 1, says: true, isLater: true},
		"after the error, an item whose end the order did not hear":    {spawned: true, lateEnd: true, after: 1, says: true},
		"the order has no line of it":                                  {says: true},
		"it had paid, and the order heard it":                          {leaves: true, after: 1, says: true},
	} {
		t.Run(name, func(t *testing.T) {
			store := journal.NewMemoryJournal()
			parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
				if !c.leaves { // with no call at all its body may have worked, and the order would have to name it
					return workflow.Do(ctx, "stock", act("stock"), in, workflow.ReadOnly())
				}
				return workflow.Do(ctx, "charge", act("charge"), in)
			})
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if c.spawned {
					parcels, err := workflow.Spawn(ctx, "parcel", parcel, []string{in})
					if err != nil {
						return "", err
					}
					if _, err := workflow.Wait(ctx, "parcels", parcels.Done()); err != nil {
						return "", err
					}
				} else if _, err := workflow.Call(ctx, "parcel", parcel, in); err != nil {
					return "", err
				}
				if _, err := workflow.Do(ctx, "look", act("look"), in, workflow.ReadOnly()); err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("no courier goes there"))
			})
			if _, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); failed == nil {
				t.Fatal("setting: the order ended done")
			}
			if got := kinds(ctx, t, store); len(got) > 0 {
				t.Fatalf("setting: before the restart the check says %q", got)
			}
			if v, err := store.View(ctx, "o"); err != nil || (v.Err.Code == "permanent") == c.leaves {
				t.Fatalf("setting: the order failed with %+v, %v", v.Err, err)
			}
			lie, want := liar{store, "permanent", ""}, forGood
			if c.leaves { // its list has the old charge, so it hides the new one alone
				lie.code, lie.left, want = "partial", "parcel#0/charge#0", leavesOut
			}
			readers := agree.Readers{Store: wentOn{lie, c.before, c.after, c.says, c.lateEnd}, Run: "o"}
			if c.seen > 0 {
				readers.Ended = agree.Ends{}
				readers.Ended.See(seenAt(ctx, t, lie, c.seen, c.resumed))
			}
			if c.isLater {
				if got := kindsFrom(ctx, t, readers, agree.ErrorLater); len(got) > 0 {
					t.Errorf("no error can know of it, and the check says %q", got)
				}
				return
			}
			if got := kindsFrom(ctx, t, readers, agree.AskedError); !slices.Equal(got, []string{want}) {
				t.Errorf("the check says %q, want %q", got, want)
			}
		})
	}
}

// wentOn is a store in which the child of the order paid again at last, and the page of the order has a line for
// each restart of it: before the last call of the order, and after all that it saved.
type wentOn struct {
	journal.InlineStore
	before, after int
	says, lateEnd bool
}

func (w wentOn) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := w.InlineStore.View(ctx, run)
	if err != nil {
		return v, err
	}
	v.Records = slices.Clone(v.Records)
	for i := range v.Records { // room between what the run saved
		v.Records[i].Seq *= 10
		if v.Records[i].Kind == journal.KindSignal { // the clock of the store is ahead of that of the host
			v.Records[i].At = v.Records[i].At.Add(time.Hour)
			if w.lateEnd {
				v.Records[i].Seq = 900
			}
		}
	}
	if run != "o" {
		v.Records = append(v.Records, journal.Record{
			Key: "again#0", Kind: journal.KindDo, Action: "charge", Status: journal.StatusDone, Attempt: v.Attempt, Seq: 1000, Request: "again", Keyed: true,
		})
		return v, nil
	}
	look := v.Records[slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == "look#0" })]
	line := fmt.Sprintf("{\"msg\":\"run %s, below this one, was started again alone: what this run heard of it may not hold any more\"}", v.Children[0].Run)
	early := v.LastPass.Add(-time.Hour)
	for i := range w.before {
		v.Page = append(v.Page, journal.Record{Kind: journal.KindEvent, Seq: look.Seq - 1 - int64(i), Ended: early, Output: []byte(line)})
	}
	for i := range w.after {
		v.Page = append(v.Page, journal.Record{Kind: journal.KindEvent, Seq: 1000 + int64(i), Ended: early, Output: []byte(line)})
	}
	if w.says {
		said := *v.Err
		said.Msg += "; a run below it was started again alone since: ask undo.Plan what stands before you pay or give back by hand"
		v.Err = &said
	}
	return v, nil
}

// seenAt is the order as somebody saw it who came when its last number was seq. isOlder: what was seen is
// an error before that of now.
func seenAt(ctx context.Context, t *testing.T, store journal.InlineStore, seq int64, isOlder bool) journal.View {
	t.Helper()
	v, err := store.View(ctx, "o")
	if err != nil {
		t.Fatal(err)
	}
	v.Page = append(slices.Clone(v.Page), journal.Record{Kind: journal.KindEvent, Seq: seq})
	if isOlder {
		v.LastPass = v.LastPass.Add(-time.Second)
	}
	return v
}

// Whoever sees one error twice keeps the first number, also when the words of a restart came to it since. A
// run that is resumed has a new error in the same attempt, with a number of its own.
func TestASecondErrorOfAnAttemptIsSeenAnew(t *testing.T) {
	began := time.Unix(1000, 0)
	at := func(pass time.Time, msg string, last int64) journal.View {
		return journal.View{Run: "o", Generation: 1, Attempt: 1, Status: journal.RunFailed, LastPass: pass,
			Err: &journal.SavedError{Msg: msg}, Records: []journal.Record{{Key: "look#0", Seq: last}}}
	}
	const words = "; a run below it was started again alone since: ask undo.Plan what stands before you pay or give back by hand"
	first := agree.Ends{}
	first.See(at(began, "no courier", 20))
	for name, c := range map[string]struct {
		again journal.View
		isNew bool
	}{
		"the same":                             {again: at(began, "no courier", 20)},
		"a restart came since":                 {again: at(began, "no courier"+words, 21)},
		"resumed, and the same words":          {again: at(began.Add(1), "no courier", 21), isNew: true},
		"resumed on a clock that stands still": {again: at(began, "no van", 21), isNew: true},
	} {
		t.Run(name, func(t *testing.T) {
			seen, want := maps.Clone(first), maps.Clone(first)
			seen.See(c.again)
			if c.isNew {
				want = agree.Ends{}
				want.See(c.again)
			}
			if !maps.Equal(seen, want) {
				t.Errorf("seen is %v, want %v", seen, want)
			}
		})
	}
	waits := at(began.Add(2), "", 30)
	waits.Status, waits.Err = journal.RunWaiting, nil
	seen := maps.Clone(first)
	if seen.See(waits); !maps.Equal(seen, first) {
		t.Errorf("a run that waits has no error, and seen is %v, want %v", seen, first)
	}
}
