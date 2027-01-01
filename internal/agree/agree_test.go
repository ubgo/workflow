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
	said.Msg, _, _ = strings.Cut(said.Msg, "; not given back: ")
	if l.left != "" {
		said.Msg += "; not given back: " + l.left
	}
	v.Err = &said
	return v, nil
}

// The check hears each lie in the error of an order that fails for good, and nothing in the error that
// the library wrote.
func TestALieInTheErrorOfARunIsHeard(t *testing.T) {
	const (
		leavesOut = "the error of the run leaves out what Standings says is left"
		isBack    = "the error of the run names what Standings says is given back or did nothing"
		forGood   = "the error of the run is permanent, and Standings says that something is left"
	)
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
			name: "nothing is left, by a permanent error that quotes the list of a child", code: "permanent", lie: "rent#0", want: forGood,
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
			name: "a child that gave its charge back is named", lie: "month#0", want: isBack,
			does: func(ctx workflow.Ctx, in string) error {
				_, err := workflow.Call(ctx, "month", givesBack, in)
				return err
			},
		},
		{
			name: "children of a Spawn that gave their charges back are named", lie: "month#0", want: isBack,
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
			if got := kinds(ctx, t, liar{store, cmp.Or(c.code, journal.CodePartial), c.lie}); !slices.Contains(got, c.want) {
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
	report, err := agree.Readers{Store: store, Run: "o"}.Contradict(ctx)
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
	want := "the error of the run is permanent, and Standings says that something is left"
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
		{"the charge is missing", false, words, "the error of the run leaves out what Standings says is left"},
		{"the deleted history is missing", false, "g2/charge#0", "the error of the run leaves out what Standings says is left"},
		{"nothing of the deleted history is left", true, "g2/charge#0, " + words, "the error of the run names a deleted history that Standings says is given back"},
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
	want := "the error of the run is permanent, and Standings says that something is left"
	late := endedLater{older{store, journal.PrunedStretch{Stood: true, Instance: "before"}}}
	if got := kinds(ctx, t, liar{late, "permanent", ""}); !slices.Equal(got, []string{want}) {
		t.Errorf("the check says %q, want %q", got, want)
	}
}

// An error that quotes that of a run below speaks of the calls of that run, and the order has a
// deleted generation of the same number. Its own list, behind the same words, is held.
func TestAQuotedListIsNotThatOfTheRun(t *testing.T) {
	const list = "; not given back: what generation 1 did, whose history was deleted"
	ctx, store := context.Background(), journal.NewMemoryJournal()
	parcel := workflow.Define("parcel", func(workflow.Ctx, string) (string, error) {
		return "", errors.New("no courier" + list)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "parcel", parcel, in) })
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	given := older{store, journal.PrunedStretch{Stood: true, NothingLeft: true, Instance: "before"}}
	if got := kindsOf(ctx, t, given, agree.AskedPruned); len(got) > 0 {
		t.Errorf("the order quotes its parcel, and the check says %q", got)
	}
	want := "the error of the run names a deleted history that Standings says is given back"
	if got := kinds(ctx, t, liar{given, journal.CodePartial, "parcel#0, what generation 1 did, whose history was deleted"}); !slices.Contains(got, want) {
		t.Errorf("the order says it itself: the check says %q, want %q among them", got, want)
	}
}

// A deleted generation of a child was given back with the child. The child may still name it when it
// had started children, for its line does not say what they told, and not when it had none.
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
	const kind = "the error of the run names a deleted history that Standings says is given back"
	for children, want := range [][]string{{kind}, nil} {
		line := journal.PrunedStretch{Stood: true, SureIfDone: true, Children: children, Instance: "before"}
		below := olderBelow{store, line}
		if got := kinds(ctx, t, liar{below, journal.CodePartial, "parcel#0/what generation 1 did, whose history was deleted"}); !slices.Equal(got, want) {
			t.Errorf("%d children: the check says %q, want %q", children, got, want)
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
// may name it by its older place, and is held to what it says there.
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
	if got := kinds(ctx, t, liar{store, journal.CodePartial, "charge#0, charge#1"}); len(got) > 0 {
		t.Errorf("both are named, one by its older place, and the check says %q", got)
	}
	if got := kinds(ctx, t, liar{store, journal.CodePartial, "charge#0, charge#1 of attempt 1"}); len(got) > 0 {
		t.Errorf("both are named, one with its attempt, and the check says %q", got)
	}
	want := "the error of the run and Standings contradict one another"
	for _, name := range []string{"charge#1", "charge#1 of attempt 1"} {
		if got := kinds(ctx, t, liar{store, journal.CodePartial, "charge#0, " + name + " (nobody knows whether it was done)"}); !slices.Contains(got, want) {
			t.Errorf("charge#1 was done, the error says that nobody knows what became of %s, and the check says %q", name, got)
		}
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
	if err == nil || !strings.Contains(err.Error(), "; not given back: ") || !strings.Contains(err.Error(), charge) || !strings.Contains(err.Error(), parcel) {
		t.Fatalf("setting: %v; want the charge and the parcel of attempt 1 left", err)
	}
	if got := kinds(ctx, t, store); len(got) > 0 {
		t.Errorf("the error is as the library wrote it, and the check says %q", got)
	}
	want := "the error of the run names an attempt of a call of which Standings says that nothing is left"
	if got := kinds(ctx, t, liar{store, journal.CodePartial, parcel + ", charge#0 of attempt 2"}); !slices.Contains(got, want) {
		t.Errorf("attempt 2 was refused, and the check says %q", got)
	}
	leavesOut := "the error of the run leaves out what Standings says is left"
	if got := kinds(ctx, t, liar{store, journal.CodePartial, parcel}); !slices.Contains(got, leavesOut) {
		t.Errorf("the charge is left out of a list that names an attempt, and the check says %q", got)
	}
}
