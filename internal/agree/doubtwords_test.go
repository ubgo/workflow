package agree_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
)

// refund is a refund that ends with err.
type refund struct{ err error }

func (refund) Name() string { return "refund" }
func (refund) Keyed() bool  { return true }
func (r refund) Run(ctx context.Context, _ string) (string, error) {
	_, _ = workflow.CallKey(ctx)
	return "back", r.err
}

// A refund went out for what the error of an order lists as not given back, and nobody knows whether
// it worked, or what it was for. The error has to say so. The check hears an error that does not, and
// one that has a doubt of its own.
func TestADoubtThatTheErrorHidesIsHeard(t *testing.T) {
	const (
		hidesDoubt  = "the error of the run says that something was not given back, and nobody knows whether it was"
		hidesRefund = "the error of the run says that a call was not given back, and hides the refund of it"
		doubts      = "the error of the run says that something may have been given back, and Standings says that it was not"
		words       = " (it may have been given back)"
	)
	no, lost := workflow.Permanent(errors.New("the bank is closed")), errors.New("no reply")
	// pay charges, and makes a refund of it that ends with err.
	pay := func(ctx workflow.Ctx, in string, err error) error {
		if _, err := workflow.Do(ctx, "charge", act("charge"), in); err != nil {
			return err
		}
		paid, _ := workflow.LastCall(ctx)
		_, err = workflow.Do(workflow.Compensating(ctx, paid), "refund", refund{err}, in)
		return err
	}
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) { return "", pay(ctx, in, no) })
	for _, c := range []struct {
		name string
		does func(workflow.Ctx, string) error // it has to fail, but for the last call
		left string                           // what the error lists
		want []string                         // what the check hears when it is listed without a doubt
	}{
		{"its own refund got no answer", func(ctx workflow.Ctx, in string) error { return pay(ctx, in, lost) }, "charge#0", []string{hidesRefund}},
		{"its own refund was refused", func(ctx workflow.Ctx, in string) error { return pay(ctx, in, no) }, "charge#0", nil},
		{"the refund of the child was refused, and its own is done", func(ctx workflow.Ctx, in string) error {
			_, err := workflow.Call(ctx, "parcel", parcel, in)
			paid, _ := workflow.LastCall(ctx)
			if _, err := workflow.Do(workflow.Compensating(ctx, paid), "transfer", act("transfer"), in); err != nil {
				return nil // the setting fails
			}
			return err
		}, "parcel#0/charge#0", []string{hidesDoubt}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, store := context.Background(), journal.NewMemoryJournal()
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if err := c.does(ctx, in); err == nil {
					return "", errors.New("setting: nothing was refused")
				}
				return "", workflow.Permanent(errors.New("no courier goes there"))
			})
			_, failed := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o"))
			if failed == nil || !strings.Contains(failed.Error(), "; not given back: "+c.left) {
				t.Fatalf("setting: the order ended with %v", failed)
			}
			if got := kinds(ctx, t, store); len(got) > 0 {
				t.Errorf("the error is as the library wrote it, and the check says %q:\n%v", got, failed)
			}
			if got := kinds(ctx, t, liar{store, journal.CodePartial, c.left}); !slices.Equal(got, c.want) {
				t.Errorf("of a list without a doubt the check says %q, want %q", got, c.want)
			}
			want := []string{doubts}
			if c.want != nil {
				want = nil
			}
			if got := kinds(ctx, t, liar{store, journal.CodePartial, c.left + words}); !slices.Equal(got, want) {
				t.Errorf("of a list with a doubt the check says %q, want %q", got, want)
			}
		})
	}
}

// An order gives back what its child left, or tries to, and then returns the error of the child. That
// error ends with the list of what the child left, which was true when the child ended.
func TestAQuotedListHidesNoRefund(t *testing.T) {
	const sinceIsLeft = "the error of the run says that something was given back since, and Standings says that it stands or may"
	const hides = "the error of the run quotes that a run below left something, and hides that it was given back, or may have been"
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", act("charge"), in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	for name, c := range map[string]struct {
		refund error
		isMade bool   // the order makes a refund
		behind string // what the order says behind the error of the child
		want   []string
	}{
		"nobody gave it back":      {nil, false, "", nil},
		"the refund is done":       {nil, true, "", []string{hides}},
		"the refund was refused":   {workflow.Permanent(errors.New("the bank is closed")), true, "", nil},
		"the refund got no answer": {errors.New("no reply"), true, "", []string{hides}},

		"done, and said":              {nil, true, "; given back since: parcel#0/charge#0", nil},
		"done, and another is said":   {nil, true, "; given back since: parcel#1/charge#0", []string{hides}},
		"none, and said to be done":   {nil, false, "; given back since: parcel#0/charge#0", []string{sinceIsLeft}},
		"no answer, and said as done": {errors.New("no reply"), true, "; given back since: parcel#0/charge#0", []string{sinceIsLeft}},

		"an older attempt is left":        {nil, false, "; given back since: parcel#0; not given back: parcel#0 of attempt 1", nil},
		"a call of an older one is left":  {nil, false, "; given back since: parcel#0; not given back: parcel#0 of attempt 1/charge#0", nil},
		"an older one of another is left": {nil, false, "; given back since: parcel#0; not given back: box#0 of attempt 1", []string{sinceIsLeft}},

		"a part is left, and named":         {nil, false, "; given back since: parcel#0 (but not all of it); not given back: parcel#0/charge#0", nil},
		"a part is left, and not spoken of": {nil, false, "; given back since: parcel#0 (but not all of it)", []string{sinceIsLeft}},
		"all is left, and a part is named":  {nil, false, "; given back since: parcel#0; not given back: parcel#0/charge#0", []string{sinceIsLeft}},

		"back, and only another is named": {nil, true, "; not given back: parcel#0/hold#0 (it may have been given back)", []string{hides}},

		"the flow put words behind": {nil, true, "\nthe shop is closed", []string{hides}},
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
			if failed == nil || !strings.Contains(failed.Error(), "parcel#0: no courier goes there; not given back: charge#0") {
				t.Fatalf("setting: the order ended with %v", failed)
			}
			report, err := agree.Readers{Store: store, Run: "o"}.Contradict(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(report.Found) > 0 {
				t.Errorf("the error is as the library wrote it, and the check says %q:\n%v", report.Found, failed)
			}
			var got []string
			for _, x := range quoted(ctx, t, store, c.behind) {
				got = append(got, x.Kind)
			}
			if !slices.Equal(got, c.want) {
				t.Errorf("of an error that ends with the list of the child the check says %q, want %q", got, c.want)
			}
		})
	}
}

// quoted is what the check says of the order when its error is that of the child and these words.
func quoted(ctx context.Context, t *testing.T, store journal.InlineStore, behind string) []agree.Contradiction {
	t.Helper()
	report, err := agree.Readers{Store: endsAsChild{store, behind}, Run: "o"}.Contradict(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return report.Found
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
	said.Msg, v.Err = "parcel#0: no courier goes there; not given back: charge#0"+e.behind, &said
	return v, nil
}
