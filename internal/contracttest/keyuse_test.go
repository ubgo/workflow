package contracttest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A charge goes out under the call's key and its reply is lost. The next try finds
// the customer closed and says a definite no before it reads the key. That is no
// answer to the charge: it may have happened, and it is asked for under the same key.
func TestANoOfADoBeforeItsKeyIsNoAnswerToTheCharge(t *testing.T) {
	for name, c := range map[string]struct {
		tries int
		lose  func(ctx context.Context) error // how the reply is lost, after the key was read
		under string                          // what makes the call: "", "child" or "refund"
	}{
		"in the next try":      {tries: 3},
		"after a reset":        {tries: 1},
		"after a timeout":      {tries: 3, lose: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }},
		"after a snooze":       {tries: 3, lose: func(context.Context) error { return workflow.Snooze(0) }},
		"in a child":           {tries: 3, under: "child"},
		"as a compensation":    {tries: 3, under: "refund"},
		"reset, compensating":  {tries: 1, under: "refund"},
		"after a panic":        {tries: 3, lose: func(context.Context) error { panic("boom") }},
		"after a lost request": {tries: 3, lose: func(context.Context) error { return context.Canceled }},
		"in a child's attempt": {tries: 1, under: "child"},
	} {
		t.Run(name, func(t *testing.T) {
			st, n := journal.NewMemoryJournal(), 0
			var sent []string
			var heard []error
			act := tryAct(true, func(ctx context.Context) (string, error) {
				if n++; n == 2 {
					return "", workflow.Permanent(errors.New("the customer is closed"))
				}
				sent = append(sent, callKey(ctx))
				if n > 1 {
					return "charged", nil
				}
				if c.lose != nil {
					return "", c.lose(ctx)
				}
				return "", errLost
			})
			charge := func(ctx workflow.Ctx, in string) (string, error) {
				out, err := workflow.Do(ctx, "charge", act, in, workflow.Timeout(20*time.Millisecond),
					workflow.Retry(workflow.RetryPolicy{Attempts: c.tries, Initial: time.Nanosecond}))
				if err != nil {
					heard = append(heard, err)
				}
				return out, err
			}
			child := workflow.Define("child", charge)
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				switch c.under {
				case "child":
					return workflow.Call(ctx, "pay", child, in)
				case "refund":
					if _, err := workflow.Run(ctx, "take", func(context.Context) (string, error) { return "taken", nil }); err != nil {
						return "", err
					}
					ref, _ := workflow.LastCall(ctx)
					return charge(workflow.Compensating(ctx, ref), in)
				}
				return charge(ctx, in)
			})
			run := func(more ...workflow.InlineOption) (string, error) {
				return workflow.RunInline(bg, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...)
			}
			from := "charge#0"
			if c.under == "child" {
				from = "pay#0"
			}
			_, err := run()
			if n == 1 {
				_, err = run(workflow.ResetFrom(from))
			}
			if n != 2 || err == nil {
				t.Fatalf("%d tries, %v", n, err)
			}
			if c.tries > 1 { // the call that sent the charge is the one that heard the no
				if last := heard[len(heard)-1]; workflow.IsPermanent(last) {
					t.Errorf("the charge may stand, and the flow hears a definite no: %v", last)
				}
			}
			stands := 0
			err = journal.Standings(func(id journal.RunID) (journal.View, error) { return st.View(bg, id) }, "r", func(s journal.Standing) error {
				if s.Record.ID == "charge" && !s.Done {
					stands++
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if c.under != "refund" && stands != 1 { // a refund is judged with what it gives back
				t.Errorf("%d charges may stand, want 1", stands)
			}
			if out, err := run(workflow.ResetFrom(from)); err != nil || out != "charged" {
				t.Fatalf("%q, %v", out, err)
			}
			if len(sent) != 2 || sent[0] != sent[1] {
				t.Errorf("the charges went out under %q, want one key", sent)
			}
		})
	}
}

// A no under the key is the provider's answer for every try before it, also one after
// which another try had said no without the key. The next charge is a new request.
func TestANoUnderTheKeySettlesTheTriesBefore(t *testing.T) {
	st, n := journal.NewMemoryJournal(), 0
	var sent []string
	act := tryAct(true, func(ctx context.Context) (string, error) {
		if n++; n == 2 { // before the key
			return "", errLost
		}
		sent = append(sent, callKey(ctx))
		switch n {
		case 1:
			return "", errLost
		case 3:
			return "", errNo
		}
		return "charged", nil
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", act, in, workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Nanosecond}))
	})
	_, err := workflow.RunInline(bg, fl, "o", workflow.Store(st), workflow.RunIDOf("r"))
	if n != 3 || !workflow.IsPermanent(err) {
		t.Fatalf("%d tries, %v", n, err)
	}
	if _, err := workflow.RunInline(bg, fl, "o", workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("charge#0")); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 3 || sent[0] != sent[1] || sent[1] == sent[2] {
		t.Errorf("the charges went out under %q, want a new key after the provider's no", sent)
	}
}
