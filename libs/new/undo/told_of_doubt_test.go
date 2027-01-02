package undo_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// toldBy is all that a plan says, without its mark, which is no text for a person.
func toldBy(t *testing.T, p undo.Preview, err error) string {
	t.Helper()
	p.Mark = ""
	b, jerr := json.Marshal(p)
	if jerr != nil {
		t.Fatal(jerr)
	}
	if err != nil {
		return string(b) + " " + err.Error()
	}
	return string(b)
}

// A charge made in a workflow.Run is in Passed: "look yourself". When the flow sent a refund of
// it and nobody knows whether that worked, the plan has to say so, as it does for a Do and for the
// body of a job: who gives back by hand what Passed names would else give it back twice.
func TestPassedTellsOfARefundInDoubt(t *testing.T) {
	for _, how := range []string{"a Do", "a Run", "a Run in a child"} {
		t.Run(how, func(t *testing.T) {
			ctx, b := context.Background(), &book{}
			charge := act{name: "charge", keyed: true, book: b}
			refund := act{name: "refund", keyed: true, fail: func(string) error { return errors.New("no reply") }}
			byRun := func(ctx workflow.Ctx, in string) (string, error) {
				return workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "receipt", nil })
			}
			pay := workflow.Define("pay", byRun)
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				var err error
				switch how {
				case "a Do":
					_, err = workflow.Do(ctx, "charge", sendsKey{charge}, in)
				case "a Run":
					_, err = byRun(ctx, in)
				default:
					_, err = workflow.Call(ctx, "pay", pay, in)
				}
				if err != nil {
					return "", err
				}
				paid, _ := workflow.LastCall(ctx)
				_, err = workflow.Do(workflow.Compensating(ctx, paid), "refund", sendsKey{refund}, in)
				return "", err
			})
			store := newStore()
			_, err := workflow.RunInline(ctx, fl, "7", workflow.Store(store), workflow.RunIDOf("o"))
			if err == nil || !strings.Contains(err.Error(), "no reply") {
				t.Fatalf("setting: %v", err)
			}
			in := false
			if err := journal.Standings(func(id journal.RunID) (journal.View, error) { return store.View(ctx, id) }, "o", func(s journal.Standing) error {
				in = in || s.Record.Key == "charge#0" && s.Word == journal.UndoneUnknown
				return nil
			}); err != nil || !in {
				t.Fatalf("setting: journal.Standings does not have the charge in doubt: %v", err)
			}
			p, err := undo.Plan(ctx, store, "o", actions(t, charge))
			if said := toldBy(t, p, err); !strings.Contains(said, "refund#0") {
				t.Errorf("the plan says nothing of refund#0, which may have given the charge back: %s", said)
			}
		})
	}
}

// A refund that sends no key got no answer, and its second try was done. So the money may be
// back twice. The plan must not read as it does after one clean refund. Of a charge with the same
// history undo asks a person.
func TestARefundThatMayHaveBeenDoneTwiceIsTold(t *testing.T) {
	twice := workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond})
	said := map[bool]string{}
	for _, lost := range []bool{false, true} {
		ctx, tries := context.Background(), 0
		charge := act{name: "charge", keyed: true, book: &book{}}
		refund := act{name: "refund", runs: &tries, fail: func(string) error {
			if lost && tries == 1 {
				return errors.New("no reply")
			}
			return nil
		}}
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Do(ctx, "charge", sendsKey{charge}, in); err != nil {
				return "", err
			}
			paid, _ := workflow.LastCall(ctx)
			return workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, in, twice)
		})
		store := newStore()
		if _, err := workflow.RunInline(ctx, fl, "7", workflow.Store(store), workflow.RunIDOf("o")); err != nil {
			t.Fatalf("setting: %v", err)
		}
		v, err := store.View(ctx, "o")
		if err != nil {
			t.Fatal(err)
		}
		last := v.Records[len(v.Records)-1]
		if last.Key != "refund#0" || last.Status != journal.StatusDone || last.Unsure != lost {
			t.Fatalf("setting: %+v, want a refund that is done, and unsure: %v", last, lost)
		}
		p, err := undo.Plan(ctx, store, "o", actions(t, charge))
		said[lost] = toldBy(t, p, err)
	}
	if said[true] == said[false] {
		t.Errorf("after a refund that may have paid twice the plan reads as after a clean one: %s", said[true])
	}
}

// counter is a charge that sends its key, works, and has a result that JSON cannot hold.
type counter struct{}

func (counter) Name() string                                 { return "count" }
func (counter) Keyed() bool                                  { return true }
func (counter) Run(context.Context, string) (float64, error) { return math.NaN(), nil }

// The work of a call was done, and its result could not be saved. The plan says that, and not
// that nobody knows whether it happened.
func TestWorkWithAnUnsavedResultIsToldAsDone(t *testing.T) {
	ctx, store := context.Background(), newStore()
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Do(ctx, "count", counter{}, in)
		return "", err
	})
	if _, err := workflow.RunInline(ctx, fl, "7", workflow.Store(store), workflow.RunIDOf("o")); !errors.Is(err, workflow.ErrUnsaved) {
		t.Fatalf("setting: %v", err)
	}
	_, err := undo.Plan(ctx, store, "o", nil)
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "it was done, and its result was not saved") || strings.Contains(err.Error(), "nobody knows") {
		t.Errorf("the plan says: %v", err)
	}
}
