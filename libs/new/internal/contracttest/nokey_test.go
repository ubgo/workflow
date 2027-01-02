package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// An order pays, and the parcel cannot be sent. After a reset the charge goes through an
// action that sends no key, and that one is refused. After the next reset the first action is
// back. The bank knows a charge by its key, so it must get the first key again: with another
// one the customer pays twice. Once for the run's own call, and once for a call of a child.
func TestAChargeKeepsItsKeyOverANoOfAnActionWithoutOne(t *testing.T) {
	for name, inChild := range map[string]bool{"in the run": false, "in a child": true} {
		for how, second := range map[string]string{"one name": "bank", "another name": "other.bank"} {
			t.Run(name+", "+how, func(t *testing.T) {
				st, attempt := journal.NewMemoryJournal(), 0
				paid := map[string]int{} // at the first bank, by key
				var sent []string
				var heard []error
				first := funcAct[string, string]{"bank", true, func(ctx context.Context, _ string) (string, error) {
					k := callKey(ctx)
					sent = append(sent, k)
					paid[k]++
					return "charged", nil
				}}
				plain := funcAct[string, string]{second, false, func(context.Context, string) (string, error) { return "", errNo }}
				body := func(ctx workflow.Ctx, in string) (string, error) {
					charge := first
					if attempt == 2 {
						charge = plain
					}
					if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
						heard = append(heard, err)
						return "", err
					}
					return workflow.Run(ctx, "ship", func(context.Context) (string, error) {
						if attempt == 1 {
							return "", errLost
						}
						return "sent", nil
					})
				}
				child := workflow.Define("parcel", body)
				fl, from := workflow.Define("order", body), "charge#0"
				if inChild {
					from = "parcel#0"
					fl = workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
						return workflow.Call(ctx, "parcel", child, in)
					})
				}
				run := func(more ...workflow.InlineOption) (string, error) {
					attempt++
					return workflow.RunInline(bg, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...)
				}
				if _, err := run(); err == nil || len(sent) != 1 || sent[0] == "" {
					t.Fatalf("setting: attempt 1 charges and then fails: %v, keys %q", err, sent)
				}
				if _, err := run(workflow.ResetFrom(from)); err == nil || len(sent) != 1 || len(heard) != 1 {
					t.Fatalf("setting: attempt 2 is refused by the action without a key: %v, keys %q, heard %v", err, sent, heard)
				}
				if workflow.IsPermanent(heard[0]) {
					t.Errorf("setting: the flow hears a plain no, and attempt 1 charged: %v", heard[0])
				}

				v, err := st.View(bg, "r")
				if err != nil {
					t.Fatal(err)
				}
				read := func(id journal.RunID) (journal.View, error) { return st.View(bg, id) }
				plan, err := journal.PlanReset(v, journal.ResetRequest{From: from}, read)
				if err != nil {
					t.Fatalf("setting: the reset is allowed: %v", err)
				}
				out, err := run(workflow.ResetFrom(from))
				if err != nil || out != "sent" || len(sent) != 2 {
					t.Fatalf("setting: attempt 3 charges and sends: %q, %v, keys %q", out, err, sent)
				}
				if len(paid) != 1 {
					t.Errorf("the bank got two charges, under %q, and nobody asked for a new key", sent)
				}
				if notes := strings.Join(plan.Notes, "\n"); len(paid) != 1 && strings.Contains(notes, "it sends the same key") {
					t.Errorf("and the plan said that the key stays: %s", notes)
				}
			})
		}
	}
}

// The action sends its key in attempt 1, none in attempt 2, and its key again in attempt 3,
// where the bank says no. The first charge stands, so the flow must not hear that nothing
// was done: it may then pay another way.
func TestANoOfTheKeyThatIsBackIsNoPlainNo(t *testing.T) {
	st, attempt, charges := journal.NewMemoryJournal(), 0, 0
	var heard error
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Do(ctx, "charge", tryAct(attempt != 2, func(ctx context.Context) (string, error) {
			_ = callKey(ctx)
			if attempt > 1 {
				return "", errNo
			}
			charges++
			return "charged", nil
		}), in)
		if heard = err; err != nil {
			return "", err
		}
		return "", errors.New("no courier")
	})
	for attempt = 1; attempt <= 3; attempt++ {
		opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
		if attempt > 1 {
			opts = append(opts, workflow.ResetFrom("charge#0"))
		}
		if _, err := workflow.RunInline(bg, fl, "o", opts...); err == nil {
			t.Fatalf("setting: attempt %d has to fail", attempt)
		}
	}
	if charges != 1 || heard == nil {
		t.Fatalf("setting: one charge and then two refusals: %d charges, heard %v", charges, heard)
	}
	if workflow.IsPermanent(heard) {
		t.Errorf("the charge of attempt 1 stands, and in attempt 3 the flow hears a plain no: %v", heard)
	}
}

// A charge goes out with no key and gets no answer. The next release makes the action
// Keyed, and after a reset the bank refuses the charge under a key it never saw. That no
// says nothing of the first charge: a flow that heard "nothing was done" would pay with
// another card too. Only when every try before went out under the key does the no settle
// them.
func TestANoUnderAKeyIsNoAnswerToAChargeWithoutOne(t *testing.T) {
	for name, c := range map[string]struct {
		keyed []bool // of each attempt; the last one is refused, the others get no answer
		said  string // "": a plain no
	}{
		"keyed all along":              {[]bool{true, true}, ""},
		"no key, then one":             {[]bool{false, true}, "an earlier attempt sent it with no key and got no answer"},
		"a key, none, and a key again": {[]bool{true, false, true}, "an earlier attempt sent it with no key and got no answer"},
		"none, then a key twice":       {[]bool{false, true, true}, "an earlier attempt sent it with no key and got no answer"},
		"never a key":                  {[]bool{false, false}, "an earlier attempt sent it and got no answer"},
	} {
		t.Run(name, func(t *testing.T) {
			st, attempt, sent := journal.NewMemoryJournal(), 0, 0
			var heard error
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				keyed, last := c.keyed[attempt], attempt == len(c.keyed)-1
				_, heard = workflow.Do(ctx, "charge", tryAct(keyed, func(ctx context.Context) (string, error) {
					sent++
					if keyed {
						_ = callKey(ctx)
					}
					if last {
						return "", errNo
					}
					return "", errLost
				}), in)
				return "", heard
			})
			for attempt = range c.keyed {
				opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
				if attempt > 0 {
					opts = append(opts, workflow.ResetFrom("charge#0"))
				}
				if _, err := workflow.RunInline(bg, fl, "o", opts...); err == nil || sent != attempt+1 {
					t.Fatalf("setting: attempt %d sends one charge and fails: %v, %d sent", attempt+1, err, sent)
				}
			}
			if plain := workflow.IsPermanent(heard); plain != (c.said == "") {
				t.Errorf("the flow hears a plain no: %v, want %v: %v", plain, c.said == "", heard)
			}
			if !strings.Contains(heard.Error(), c.said) {
				t.Errorf("the flow hears %q, want %q in it", heard, c.said)
			}
		})
	}
}
