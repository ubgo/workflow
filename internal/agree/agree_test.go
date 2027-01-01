package agree_test

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
)

type act string

func (a act) Name() string                                     { return string(a) }
func (act) Keyed() bool                                        { return true }
func (a act) Run(_ context.Context, in string) (string, error) { return string(a) + " of " + in, nil }

// The list at the end of the error of a run stands between these.
const listMark, listEnd = "; may still stand: ", " (undo.Plan says what does)"

// What the check says of a list.
const (
	leavesOut  = "the error of the run leaves out what stands or may"
	forGood    = "the error of the run is permanent, and something stands or may"
	listsGood  = "the error of the run is permanent, and lists what may still stand"
	quotesOnly = "the error of the run quotes the list of a run below, and says nothing of its own"
	namesBack  = "the error of the run names a call of its own of which nothing is left"
	namesNone  = "the error of the run names what no history has"
)

// liar is a store in which the error of the order says something else.
type liar struct {
	journal.InlineStore
	code, left string
}

func (l liar) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := l.InlineStore.View(ctx, run)
	if err != nil || run != "o" || v.Err == nil {
		return v, err
	}
	said := *v.Err
	said.Code = l.code
	said.Msg, _, _ = strings.Cut(said.Msg, listMark)
	if l.left != "" {
		said.Msg += listMark + l.left + listEnd
	}
	v.Err = &said
	return v, nil
}

// The check hears each lie in the error of an order that fails for good, and nothing in the error that
// the library wrote.
func TestALieInTheErrorOfARunIsHeard(t *testing.T) {
	pays := func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", act("charge"), in)
	}
	job := workflow.Define("job", func(workflow.Ctx, string) (string, error) { return "worked", nil })
	givesBack := workflow.Define("month", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := pays(ctx, in); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		return workflow.Do(workflow.Compensating(ctx, paid), "refund", act("refund"), in)
	})
	for _, c := range []struct {
		name string
		does func(workflow.Ctx, string) error
		code string // of the lie: partial where it is not said
		lie  string
		want string
		// isSpare: nothing is left of what the lie names. That is one name too many, which is counted and no fault.
		isSpare bool
	}{
		{
			name: "one of two charges is left out", lie: "charge#1", want: leavesOut,
			does: func(ctx workflow.Ctx, in string) error {
				_, err := pays(ctx, in)
				_, err2 := pays(ctx, in+" again")
				return errors.Join(err, err2)
			},
		},
		{
			name: "a charge is left out beside the body of a job", lie: "job#0/the work of the body", want: leavesOut,
			does: func(ctx workflow.Ctx, in string) error {
				_, err := pays(ctx, in)
				_, err2 := workflow.Call(ctx, "job", job, in)
				return errors.Join(err, err2)
			},
		},
		{
			name: "nothing is left, by a permanent error", code: "permanent", want: forGood,
			does: func(ctx workflow.Ctx, in string) error { _, err := pays(ctx, in); return err },
		},
		{
			name: "nothing is left, by a permanent error that quotes the list of a child", code: "permanent", lie: "rent#0", want: listsGood,
			does: func(ctx workflow.Ctx, in string) error { _, err := pays(ctx, in); return err },
		},
		{
			name: "nothing is left of a job, by a permanent error", code: "permanent", want: forGood,
			does: func(ctx workflow.Ctx, in string) error { _, err := workflow.Call(ctx, "job", job, in); return err },
		},
		{
			name: "a job is left out", lie: "charge#0", want: leavesOut,
			does: func(ctx workflow.Ctx, in string) error {
				_, err := pays(ctx, in)
				_, err2 := workflow.Call(ctx, "job", job, in)
				return errors.Join(err, err2)
			},
		},
		{
			name: "a child that gave its charge back is named", lie: "month#0", isSpare: true,
			does: func(ctx workflow.Ctx, in string) error {
				_, err := workflow.Call(ctx, "month", givesBack, in)
				return err
			},
		},
		{
			name: "children of a Spawn that gave their charges back are named", lie: "month#0", isSpare: true,
			does: func(ctx workflow.Ctx, in string) error {
				g, err := workflow.Spawn(ctx, "month", givesBack, []string{"may", "june"})
				if err != nil {
					return err
				}
				_, err = workflow.Wait(ctx, "all", g.Done())
				return err
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, store := context.Background(), journal.NewMemoryJournal()
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if err := c.does(ctx, in); err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("no parcel"))
			})
			_, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o"))
			v, verr := store.View(ctx, "o")
			if err == nil || verr != nil || v.Err == nil {
				t.Fatalf("setting: %v, %v, %+v", err, verr, v.Err)
			}
			t.Log(v.Err.Msg)
			if got := kinds(ctx, t, store); len(got) > 0 {
				t.Errorf("of a true error the check says %q", got)
			}
			lies := liar{store, cmp.Or(c.code, journal.CodePartial), c.lie}
			if c.isSpare {
				if got := kindsOf(ctx, t, lies, agree.ErrorSpare); len(got) > 0 {
					t.Errorf("a name too many is no fault, and the check says %q", got)
				}
			} else if got := kinds(ctx, t, lies); !slices.Contains(got, c.want) {
				t.Errorf("the check hears %q, want %q", got, c.want)
			}
		})
	}
}

// kinds are the contradictions that the check finds in the order.
func kinds(ctx context.Context, t *testing.T, store journal.InlineStore) (kinds []string) {
	t.Helper()
	return kindsOf(ctx, t, store, agree.AskedError)
}

// kindsOf are the kinds of contradictions that the check finds, when who was asked.
func kindsOf(ctx context.Context, t *testing.T, store journal.InlineStore, who string) (kinds []string) {
	t.Helper()
	return kindsFrom(ctx, t, agree.Readers{Store: store, Run: "o"}, who)
}

// kindsFrom is kindsOf for readers who know more than the store.
func kindsFrom(ctx context.Context, t *testing.T, readers agree.Readers, who string) (kinds []string) {
	t.Helper()
	report, err := readers.Contradict(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(report.Asked, who) {
		t.Errorf("want %q, and asked were only %q", who, report.Asked)
	}
	for _, c := range report.Found {
		kinds = append(kinds, c.Kind)
	}
	return kinds
}

// older is a store in which the order had a generation before, whose history was deleted.
type older struct {
	journal.InlineStore
	line journal.PrunedStretch
}

func (o older) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := o.InlineStore.View(ctx, run)
	if err == nil && run == "o" {
		v.Generation = 2
		v.Past = append(slices.Clone(v.Past), journal.Stretch{Instance: "before", Generation: 1, Attempt: 1, Continued: true, Pruned: &o.line})
	}
	return v, err
}

// An order that did nothing since its history was deleted fails for good: that is a lie when
// something of the deleted history stands.
func TestADeletedGenerationIsHeldToTheErrorOfARun(t *testing.T) {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	order := workflow.Define("order", func(workflow.Ctx, string) (string, error) { return "", workflow.Permanent(errors.New("no parcel")) })
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); !workflow.IsPermanent(err) {
		t.Fatalf("setting: %v", err)
	}
	if got := kinds(ctx, t, older{store, journal.PrunedStretch{Stood: true, NothingLeft: true, Instance: "before"}}); len(got) > 0 {
		t.Errorf("nothing of it is left, and the check says %q", got)
	}
	want := forGood
	if got := kinds(ctx, t, older{store, journal.PrunedStretch{Stood: true, Instance: "before"}}); !slices.Contains(got, want) {
		t.Errorf("something of it stands, and the check says %q, want %q", got, want)
	}
}

// forgetful shows the line that says something is left to the first reads, and then one that says
// nothing is: each reader after them is told that all is clear.
type forgetful struct {
	journal.InlineStore
	reads *int
}

func (f forgetful) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	line := journal.PrunedStretch{Stood: true, Instance: "before"}
	if run == "o" {
		line.NothingLeft = *f.reads <= 0
		*f.reads--
	}
	return older{f.InlineStore, line}.View(ctx, run)
}

// What is kept of a deleted history says that something was left: a reader that calls it clear is heard.
func TestADeletedHistoryIsHiddenByNobody(t *testing.T) {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	order := workflow.Define("order", func(workflow.Ctx, string) (string, error) { return "sent", nil })
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
		t.Fatal(err)
	}
	if got := kindsOf(ctx, t, older{store, journal.PrunedStretch{Stood: true, Instance: "before"}}, agree.AskedPruned); len(got) > 0 {
		t.Errorf("all say that something is left, and the check says %q", got)
	}
	for reads, want := range map[int]string{1: "Standings hides what a deleted history left", 2: "undo hides what a deleted history left"} {
		if got := kindsOf(ctx, t, forgetful{store, &reads}, agree.AskedPruned); !slices.Contains(got, want) {
			t.Errorf("the check says %q, want %q", got, want)
		}
	}
}

// The error of a run names a deleted history only when something of it is left, and beside it all else
// that is left.
func TestTheErrorNamesADeletedHistoryThatLeftSomething(t *testing.T) {
	const words = "what generation 1 did, whose history was deleted"
	ctx, store := context.Background(), journal.NewMemoryJournal()
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", act("charge"), in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no parcel"))
	})
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	for _, c := range []struct {
		says        string
		nothingLeft bool
		left, want  string
	}{
		{"both are left and named", false, "g2/charge#0, " + words, ""},
		{"only the charge is left and named", true, "g2/charge#0", ""},
		{"the charge is missing", false, words, leavesOut},
		{"the deleted history is missing", false, "g2/charge#0", leavesOut},
		{"nothing of the deleted history is left", true, "g2/charge#0, " + words, ""},
	} {
		line := journal.PrunedStretch{Stood: true, NothingLeft: c.nothingLeft, Instance: "before"}
		got := kinds(ctx, t, liar{older{store, line}, journal.CodePartial, c.left})
		if c.want == "" && len(got) > 0 || c.want != "" && !slices.Equal(got, []string{c.want}) {
			t.Errorf("%s: the check says %q, want %q", c.says, got, c.want)
		}
	}
}

// A child that an operator started again excuses what the child left, and not what a deleted
// generation of the order did.
func TestALateChildExcusesNoDeletedHistory(t *testing.T) {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	month := workflow.Define("month", func(workflow.Ctx, string) (string, error) { return "sent", nil })
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "month", month, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no parcel"))
	})
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	want := forGood
	late := endedLater{older{store, journal.PrunedStretch{Stood: true, Instance: "before"}}}
	if got := kinds(ctx, t, liar{late, "permanent", ""}); !slices.Equal(got, []string{want}) {
		t.Errorf("the check says %q, want %q", got, want)
	}
}

// An error that quotes that of a run below speaks of the calls of that run. The order ends with a word of
// its own behind it, a list or that nothing of that is left, and is held to that one.
func TestAQuotedListIsNotThatOfTheRun(t *testing.T) {
	const none = "; nothing of that is left"
	const joined = none + "\nno courier" // a run below said it, and the order joined an error of its own
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", act("charge"), in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	own := func(names string) string { return listMark + names + listEnd }
	for name, c := range map[string]struct {
		refund error
		isMade bool // the order makes a refund
		want   map[string][]string
	}{
		"nobody gave it back": {nil, false, map[string][]string{
			own("parcel#0"): nil, own("parcel#0/charge#0"): nil, "": {quotesOnly}, none: {leavesOut}, joined: {leavesOut},
			own("box#0"): {namesNone, leavesOut}, own("charge#0"): {namesNone, leavesOut},
		}},
		"the refund is done": {nil, true, map[string][]string{none: nil, joined: nil, own("parcel#0"): nil, "": {quotesOnly}}},
		"the refund was refused": {workflow.Permanent(errors.New("the bank is closed")), true, map[string][]string{
			own("parcel#0"): nil, none: {leavesOut},
		}},
		"the refund got no answer": {errors.New("no reply"), true, map[string][]string{own("parcel#0"): nil, none: {leavesOut}}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store := context.Background(), journal.NewMemoryJournal()
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				_, err := workflow.Call(ctx, "parcel", parcel, in)
				if sent, _ := workflow.LastCall(ctx); c.isMade {
					_, _ = workflow.Do(workflow.Compensating(ctx, sent), "refund", refund{c.refund}, in)
				}
				return "", err
			})
			_, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o"))
			if failed == nil || !strings.Contains(failed.Error(), "parcel#0: no courier goes there"+own("charge#0")) {
				t.Fatalf("setting: the order ended with %v", failed)
			}
			if got := kindsOf(ctx, t, store, agree.AskedUndo); len(got) > 0 {
				t.Errorf("the error is as the library wrote it, and the check says %q:\n%v", got, failed)
			}
			for behind, want := range c.want {
				if got := kindsOf(ctx, t, endsAsChild{store, behind}, agree.AskedUndo); !slices.Equal(got, want) {
					t.Errorf("of the error of the parcel and %q the check says %q, want %q", behind, got, want)
				}
			}
		})
	}
}

// endsAsChild is a store in which the error of the order is that of its child and the words
// behind it, whatever the library adds.
type endsAsChild struct {
	journal.InlineStore
	behind string
}

func (e endsAsChild) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := e.InlineStore.View(ctx, run)
	if err != nil || run != "o" || v.Err == nil {
		return v, err
	}
	said := *v.Err
	said.Code, said.Msg, v.Err = journal.CodePartial, "parcel#0: no courier goes there"+listMark+"charge#0"+listEnd+e.behind, &said
	return v, nil
}

// A deleted generation of a child was given back with the child. The child may still name it when it
// had started children, for its line does not say what they told. When it had none that is a name too many.
func TestADeletedHistoryWithChildrenIsNamedWithCare(t *testing.T) {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", act("charge"), in)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "parcel", parcel, in); err != nil {
			return "", err
		}
		sent, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, sent), "refund", act("refund"), in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no parcel"))
	})
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	for children := range 2 {
		line := journal.PrunedStretch{Stood: true, SureIfDone: true, Children: children, Instance: "before"}
		below := olderBelow{store, line}
		if got := kinds(ctx, t, liar{below, journal.CodePartial, "parcel#0/what generation 1 did, whose history was deleted"}); len(got) > 0 {
			t.Errorf("%d children: the check says %q", children, got)
		}
	}
}

// olderBelow is a store in which each run below the order had a generation before, whose history was
// deleted.
type olderBelow struct {
	journal.InlineStore
	line journal.PrunedStretch
}

func (o olderBelow) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	if run == "o" {
		return o.InlineStore.View(ctx, run)
	}
	v, err := o.InlineStore.View(ctx, run)
	if err == nil {
		v.Generation = 2
		v.Past = append(slices.Clone(v.Past), journal.Stretch{Instance: "before", Generation: 1, Attempt: 1, Continued: true, Pruned: &o.line})
	}
	return v, err
}

// endedLater is a store in which each child went on after the order had ended.
type endedLater struct{ journal.InlineStore }

func (e endedLater) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := e.InlineStore.View(ctx, run)
	if err == nil && run != "o" {
		v.Ended = v.Ended.Add(time.Hour)
	}
	return v, err
}

// The second attempt makes one of two calls again, at the place where the other one was. The error
// may name it by its older place, with the attempt that had it there.
func TestALieAboutACallThatMovedIsHeard(t *testing.T) {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	items := []string{"b", "a"}
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		for _, item := range items {
			if _, err := workflow.Do(ctx, "charge", act("charge"), item); err != nil {
				return "", err
			}
		}
		return "", workflow.Permanent(errors.New("no parcel"))
	})
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
	_, first := workflow.RunInline(ctx, order, "o1", opts...)
	items = []string{"a"}
	_, second := workflow.RunInline(ctx, order, "o1", append(opts, workflow.ResetFrom("charge#0"))...)
	if first == nil || second == nil {
		t.Fatalf("setting: the order did not fail: %v, %v", first, second)
	}
	if got := kinds(ctx, t, store); len(got) > 0 {
		t.Errorf("the error is as the library wrote it, and the check says %q: %v", got, second)
	}
	if got := kinds(ctx, t, liar{store, journal.CodePartial, "charge#0, charge#0 of attempt 1"}); len(got) > 0 {
		t.Errorf("both are named, one with its attempt, and the check says %q", got)
	}
	if got := kinds(ctx, t, liar{store, journal.CodePartial, "charge#1 of attempt 1, charge#0 of attempt 1"}); len(got) > 0 {
		t.Errorf("both are named, one by its older place, and the check says %q", got)
	}
	if got := kinds(ctx, t, liar{store, journal.CodePartial, "charge#0"}); !slices.Equal(got, []string{leavesOut}) {
		t.Errorf("the older one is missing, and the check says %q", got)
	}
	if got := kinds(ctx, t, liar{store, journal.CodePartial, "charge#0, charge#1"}); !slices.Equal(got, []string{namesNone, leavesOut}) {
		t.Errorf("the newest attempt has no charge#1, and the check says %q", got)
	}
}

// declines is a bank that says a clear no.
type declines struct{}

func (declines) Name() string { return "charge" }
func (declines) Keyed() bool  { return true }
func (declines) Run(ctx context.Context, _ string) (string, error) {
	_, _ = workflow.CallKey(ctx)
	return "", workflow.Permanent(errors.New("declined"))
}

// The first attempt of an order charges and sends a parcel, and the next two are refused the charge
// of another card. The error names what the first one left with its attempt, and a lie about another
// attempt of the same name is heard.
func TestALieAboutAnAttemptIsHeard(t *testing.T) {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	card := "a"
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		if card != "a" {
			if _, err := workflow.Do(ctx, "charge", declines{}, card); err == nil {
				return "", errors.New("setting: the bank took the card")
			}
			return "", workflow.Permanent(errors.New("no card works")) // a no of the order itself: only such an error has the list
		}
		_, err := workflow.Do(ctx, "charge", act("charge"), card)
		_, err2 := workflow.Do(ctx, "parcel", act("parcel"), card)
		return "", errors.Join(err, err2, errors.New("no courier"))
	})
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("o")}
	_, err := workflow.RunInline(ctx, order, "o1", opts...)
	for _, card = range []string{"b", "c"} {
		_, err = workflow.RunInline(ctx, order, "o1", append(opts, workflow.ResetFrom("charge#0"))...)
	}
	const charge, parcel = "charge#0 of attempt 1", "parcel#0 of attempt 1"
	if err == nil || !strings.Contains(err.Error(), listMark) || !strings.Contains(err.Error(), charge) || !strings.Contains(err.Error(), parcel) {
		t.Fatalf("setting: %v; want the charge and the parcel of attempt 1 left", err)
	}
	if got := kinds(ctx, t, store); len(got) > 0 {
		t.Errorf("the error is as the library wrote it, and the check says %q", got)
	}
	want := namesBack
	if got := kinds(ctx, t, liar{store, journal.CodePartial, parcel + ", charge#0 of attempt 2"}); !slices.Contains(got, want) {
		t.Errorf("attempt 2 was refused, and the check says %q", got)
	}
	if got := kinds(ctx, t, liar{store, journal.CodePartial, parcel}); !slices.Contains(got, leavesOut) {
		t.Errorf("the charge is left out of a list that names an attempt, and the check says %q", got)
	}
}
