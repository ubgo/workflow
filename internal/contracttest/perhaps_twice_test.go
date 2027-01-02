package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A plain job pays in its body, under its key. NextKey with "~body" makes it pay a second
// time, and the plan says so, also when the key moved on before, after a card that was declined.
func TestAPlanSaysThatNextKeyPaysAJobTwiceAlsoAfterANo(t *testing.T) {
	for name, declined := range map[string]bool{"the first key": false, "a key that moved on after a no": true} {
		t.Run(name, func(t *testing.T) {
			st, tries, paid := journal.NewMemoryJournal(), 0, map[string]bool{}
			job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
				k, _ := workflow.CallKey(ctx)
				if tries++; declined && tries == 1 {
					return "", workflow.Permanent(errors.New("declined"))
				}
				paid[k] = true
				return "paid", nil
			})
			run := func(more ...workflow.InlineOption) {
				_, _ = workflow.RunInline(bg, job, "x", append(more, workflow.Store(st), workflow.RunIDOf("j"))...)
			}
			run()
			if declined {
				run(workflow.ResetFrom(journal.FromBody))
			}
			v, err := st.View(bg, "j")
			if err != nil {
				t.Fatal(err)
			}
			if len(paid) != 1 || v.Status != workflow.StatusDone || (v.Declines[journal.BodyKey(v.Instance)] == 1) != declined {
				t.Fatalf("setting: paid under %v, %s, declines %v", paid, v.Status, v.Declines)
			}
			plan, err := journal.PlanReset(v, journal.ResetRequest{From: journal.FromBody, NextKey: []string{journal.FromBody}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			run(workflow.ResetFrom(journal.FromBody), workflow.NextKey(journal.FromBody))
			if len(paid) != 2 {
				t.Fatalf("setting: the reset pays once more: %v", paid)
			}
			if said := strings.Join(plan.Notes, "\n"); !strings.Contains(said, "NextKey gives it a new key") {
				t.Errorf("the reset paid a second time, and its plan said %q", said)
			}
		})
	}
}

// keylessBank takes no key. Its first answer is lost when loses is set, though it took the money.
type keylessBank struct {
	charges *int
	loses   bool
}

func (keylessBank) Name() string { return "bank" }
func (b keylessBank) Run(context.Context, string) (string, error) {
	if *b.charges++; b.loses && *b.charges == 1 {
		return "", errLost
	}
	return "paid", nil
}

// A charge with no key was tried twice: the first answer was lost, the second came. So two may
// stand, and each text of a plan that names the charge says it: who gives back the one that is
// shown and resets leaves the other with the customer's money.
func TestAPlanSaysThatADoneChargeMayStandTwice(t *testing.T) {
	errNoCourier := errors.New("no courier")
	retry := workflow.RetryPolicy{Attempts: 3, Initial: time.Nanosecond}
	pays := func(b keylessBank) workflow.Flow[string, string] {
		return workflow.Define("pays", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Do(ctx, "charge", b, in, workflow.Retry(retry)); err != nil {
				return "", err
			}
			return "", errNoCourier
		})
	}
	calls := func(b keylessBank) workflow.Flow[string, string] {
		return workflow.Define("calls", func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Call(ctx, "pay", pays(b), in)
		})
	}
	job := func(b keylessBank) workflow.Flow[string, string] {
		return workflow.Define("job", func(ctx workflow.Ctx, in string) (string, error) { return b.Run(ctx, in) }, workflow.JobRetry(retry))
	}
	for name, c := range map[string]struct {
		flow func(keylessBank) workflow.Flow[string, string]
		req  journal.ResetRequest
		says string // the thing that it is said of
	}{
		"its own call":                {pays, journal.ResetRequest{From: "charge#0"}, "charge#0 is done"},
		"a child that starts again":   {calls, journal.ResetRequest{From: "pay#0"}, "charge#0 is done"},
		"a child that a new replaces": {calls, journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}, "charge#0 of it is done"},
		"the body of a job":           {job, journal.ResetRequest{From: journal.FromBody}, "what it did under no key is done again"},
	} {
		for _, loses := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, an answer lost %v", name, loses), func(t *testing.T) {
				st, charges := journal.NewMemoryJournal(), 0
				_, err := workflow.RunInline(bg, c.flow(keylessBank{&charges, loses}), "o", workflow.Store(st), workflow.RunIDOf("r"))
				if err != nil && !strings.Contains(err.Error(), errNoCourier.Error()) || (charges == 2) != loses {
					t.Fatalf("setting: %d charges, %v", charges, err)
				}
				read := func(id workflow.RunID) (journal.View, error) { return st.View(bg, id) }
				v, err := read("r")
				if err != nil {
					t.Fatal(err)
				}
				plan, err := journal.PlanReset(v, c.req, read)
				if err != nil {
					t.Fatal(err)
				}
				said := strings.Join(plan.Notes, "\n")
				if loses && !strings.Contains(said, c.says+" (perhaps twice since an earlier try got no answer)") {
					t.Errorf("two charges may stand, and the plan says %q; want that of %q", said, c.says)
				}
				if !loses && strings.Contains(said, "perhaps twice") {
					t.Errorf("one charge stands, and the plan says %q", said)
				}
			})
		}
	}
}
