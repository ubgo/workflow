package agree_test

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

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
	report, err := agree.Readers{Store: store, Run: "o"}.Contradict(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(report.Asked, agree.AskedError) {
		t.Errorf("the error was not held to the history: %q", report.Asked)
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
