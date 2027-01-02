package contracttest

import (
	"context"
	"errors"
	"strings"
	"sync"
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
			var mu sync.Mutex // the action of a try that ran out of its time may still run beside the next one
			act := tryAct(true, func(ctx context.Context) (string, error) {
				mu.Lock()
				n++
				try := n
				if try != 2 {
					sent = append(sent, callKey(ctx))
				}
				mu.Unlock()
				switch {
				case try == 2:
					return "", workflow.Permanent(errors.New("the customer is closed"))
				case try > 1:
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
			last := heard[len(heard)-1]
			if workflow.IsPermanent(last) || !strings.Contains(last.Error(), "the customer is closed") {
				t.Errorf("the charge may stand, and the flow hears %v", last)
			}
			if said := strings.Contains(last.Error(), "an earlier attempt sent it under the same key and got no answer"); said != (c.tries == 1) {
				t.Errorf("with %d tries a call the flow hears %v", c.tries, last)
			}
			if c.under == "child" && workflow.IsPermanent(err) {
				t.Errorf("the parent hears a definite no: %v", err)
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

// A charge was done, and a reset asks for it again under its key. A no now, from a
// provider that forgot the key, is no news of the money that was taken: the flow must
// not hear that nothing was done. The next attempt asks under the same key.
func TestANoAfterAResetDoesNotDenyWhatWasDone(t *testing.T) {
	st, n := journal.NewMemoryJournal(), 0
	var sent []string
	charge := tryAct(true, func(ctx context.Context) (string, error) {
		sent = append(sent, callKey(ctx))
		if n++; n == 2 {
			return "", errNo
		}
		return "charged", nil
	})
	var heard []error
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			heard = append(heard, err)
			return "", err
		}
		return workflow.Run(ctx, "ship", func(context.Context) (string, error) { return "", errLost })
	})
	for range 3 {
		var from []workflow.InlineOption
		if n > 0 {
			from = append(from, workflow.ResetFrom("charge#0"))
		}
		_, _ = workflow.RunInline(bg, fl, "o", append(from, workflow.Store(st), workflow.RunIDOf("r"))...)
	}
	if len(sent) != 3 || sent[0] != sent[1] || sent[1] != sent[2] {
		t.Errorf("the charge went out under %q, want one key", sent)
	}
	if len(heard) != 1 || workflow.IsPermanent(heard[0]) || !strings.Contains(heard[0].Error(), "declined; but an earlier attempt did it under the same key") {
		t.Errorf("the flow hears %v", heard)
	}
}

// Without a key each attempt does its own work, so no later no speaks for what an
// attempt before the reset did or may have done, in a Run as in a Do. What only reads
// leaves nothing.
func TestANoAfterAResetOfACallWithoutAKey(t *testing.T) {
	for name, c := range map[string]struct {
		before error // how it ended before the reset
		opts   []workflow.CallOption
		bare   bool // a Do in place of a Run
		says   string
	}{
		"a Run that was done":           {says: "but an earlier attempt did it"},
		"a Run that got no answer":      {before: errLost, says: "but an earlier attempt sent it and got no answer"},
		"a Do that was done":            {bare: true, says: "but an earlier attempt did it"},
		"a Do that got no answer":       {before: errLost, bare: true, says: "but an earlier attempt sent it and got no answer"},
		"a Run that was refused before": {before: errNo},
		"a Run that only reads":         {opts: []workflow.CallOption{workflow.ReadOnly()}},
	} {
		t.Run(name, func(t *testing.T) {
			st, n := journal.NewMemoryJournal(), 0
			work := func(context.Context) (string, error) {
				if n++; n == 1 {
					return "", c.before
				}
				return "", errNo
			}
			var heard error
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				var err error
				if c.bare {
					_, err = workflow.Do(ctx, "pay", tryAct(false, work), in)
				} else {
					_, err = workflow.Run(ctx, "pay", work, c.opts...)
				}
				if heard = err; err != nil {
					return "", err
				}
				return workflow.Run(ctx, "ship", func(context.Context) (string, error) { return "", errLost })
			})
			for range 2 {
				var from []workflow.InlineOption
				if n > 0 {
					from = append(from, workflow.ResetFrom("pay#0"))
				}
				_, _ = workflow.RunInline(bg, fl, "o", append(from, workflow.Store(st), workflow.RunIDOf("r"))...)
			}
			if n != 2 || heard == nil || workflow.IsPermanent(heard) != (c.says == "") || !strings.Contains(heard.Error(), c.says) {
				t.Errorf("%d tries, the flow hears %v, permanent %v", n, heard, workflow.IsPermanent(heard))
			}
		})
	}
}

// Keyed allows an action that is safe to repeat without CallKey, such as one that writes
// a row under an id from its input. Its first try writes the row and loses the reply; the
// next says a definite no. The row is there, so the flow must not hear a plain no.
func TestANoOfAnActionThatNeedsNoKey(t *testing.T) {
	for name, tries := range map[string]int{"in the next try": 2, "after a reset": 1} {
		t.Run(name, func(t *testing.T) {
			st, n, rows := journal.NewMemoryJournal(), 0, map[string]bool{}
			write := funcAct[string, string]{"write", true, func(_ context.Context, id string) (string, error) {
				if n++; n == 1 {
					rows[id] = true
					return "", errLost
				}
				return "", workflow.Permanent(errors.New("the account is closed"))
			}}
			var heard error
			fl := workflow.Define("rows", func(ctx workflow.Ctx, in string) (string, error) {
				_, err := workflow.Do(ctx, "write", write, in, workflow.Retry(workflow.RetryPolicy{Attempts: tries, Initial: time.Nanosecond}))
				heard = err
				return "", err
			})
			run := func(more ...workflow.InlineOption) error {
				_, err := workflow.RunInline(bg, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...)
				return err
			}
			err := run()
			if tries == 1 {
				err = run(workflow.ResetFrom("write#0"))
			}
			if n != 2 || !rows["o"] || heard == nil || err == nil {
				t.Fatalf("setting: %d tries, rows %v, heard %v, run %v", n, rows, heard, err)
			}
			if workflow.IsPermanent(heard) || workflow.IsPermanent(err) {
				t.Errorf("the row was written, and the flow hears a definite no: %v; who waits for the run: %v", heard, err)
			}
			v, verr := st.View(bg, "r")
			if verr != nil {
				t.Fatal(verr)
			}
			if keeps := len(v.Declines) == 0; !keeps {
				t.Errorf("a no that may stand beside the row moved the key on: %v", v.Declines)
			}
			if len(v.Stands()) == 0 {
				t.Error("the row was written, and nothing is listed as standing")
			}
		})
	}
}
