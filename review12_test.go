package workflow_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/workflowtest"
)

// badErr panics in the one method named by which, the way a typed nil does.
type badErr struct{ which string }

// booms counts the panics each callback raised, so no case passes because its
// callback was never called.
var booms sync.Map // string: *atomic.Int64

func boomed(m string) int64 {
	if v, ok := booms.Load(m); ok {
		return v.(*atomic.Int64).Load()
	}
	return 0
}

func boom(m string) {
	v, _ := booms.LoadOrStore(m, new(atomic.Int64))
	v.(*atomic.Int64).Add(1)
	panic("boom in " + m)
}

func (b *badErr) boom(m string) {
	if b.which == m {
		boom(m)
	}
}
func (b *badErr) Error() string   { b.boom("Error"); return "bad" }
func (b *badErr) Unwrap() error   { b.boom("Unwrap"); return nil }
func (b *badErr) Is(error) bool   { b.boom("Is"); return false }
func (b *badErr) As(any) bool     { b.boom("As"); return false }
func (b *badErr) Permanent() bool { b.boom("Permanent"); return false }

type registeredErr struct{ N int }

func (registeredErr) Error() string { return "registered" }

var callbacks = []string{"Error", "Unwrap", "Is", "As", "Permanent", "DelayFor"}

func policyFor(which string) workflow.RetryPolicy {
	p := workflow.RetryPolicy{Attempts: 2}
	if which == "DelayFor" {
		p.DelayFor = func(error) (time.Duration, bool) { boom("DelayFor"); return 0, false }
	}
	return p
}

// noEscape runs fn and fails the test when a panic leaves it.
func noEscape(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if v := recover(); v != nil {
			t.Fatalf("%s: a panic reached the caller: %v", name, v)
		}
	}()
	before := boomed(name)
	fn()
	if boomed(name) == before {
		t.Fatalf("%s never panicked: the case proves nothing", name)
	}
}

// An app callback that panics while the core reads a failed try's or a
// body's error (the error's Error, Unwrap, Is, As or Permanent, the codes
// table's match, the policy's DelayFor) fails that try or that body once,
// under its policy: no panic reaches the caller, no record is left running,
// and each try's After runs once (design 4.6; M1 blind review 12, I1 and I2).
func TestAPanickingCallbackIsOneFailedTry(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[registeredErr](codes, "rev/r"); err != nil {
		t.Fatal(err)
	}
	for _, which := range callbacks {
		which := which
		// An action that fails once, then succeeds: retried, two Afters.
		t.Run("action/retried/"+which, func(t *testing.T) {
			n, afters := 0, 0
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
					if n++; n == 1 {
						return "", &badErr{which}
					}
					return "paid", nil
				}}, "x", workflow.Retry(policyFor(which)))
			})
			h := workflow.Hook(workflow.Hooks{After: func(context.Context, workflow.CallInfo, workflow.CallResult) { afters++ }})
			noEscape(t, which, func() {
				out, err := workflow.RunInline(bg, fl, "x", h, workflow.WithErrors(codes))
				if out != "paid" || err != nil || n != 2 || afters != 2 {
					t.Fatalf("%q %v: %d tries, %d Afters", out, err, n, afters)
				}
			})
		})
		// An action that always fails: the call ends failed, not running.
		t.Run("action/failed/"+which, func(t *testing.T) {
			n, afters := 0, 0
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
					n++
					return "", &badErr{which}
				}}, "x", workflow.Retry(policyFor(which)))
			})
			h := workflow.Hook(workflow.Hooks{After: func(context.Context, workflow.CallInfo, workflow.CallResult) { afters++ }})
			noEscape(t, which, func() {
				_, err := workflow.RunInline(bg, fl, "x", h, workflow.WithErrors(codes))
				var re *workflow.RunError
				if !errors.As(err, &re) || re.Call != "charge#0" || n != 2 || afters != 2 {
					t.Fatalf("%v: call %q, %d tries, %d Afters", err, callOf(re), n, afters)
				}
			})
		})
		// The same through workflowtest.
		t.Run("workflowtest/"+which, func(t *testing.T) {
			n := 0
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
					if n++; n == 1 {
						return "", &badErr{which}
					}
					return "paid", nil
				}}, "x", workflow.Retry(policyFor(which)))
			})
			noEscape(t, which, func() {
				if out, err := workflowtest.Check(t, fl, "x", workflowtest.Errors(codes)); out != "paid" || err != nil {
					t.Fatalf("%q %v", out, err)
				}
			})
		})
		// A plain job's body: retried under JobRetry, then failed.
		t.Run("job/"+which, func(t *testing.T) {
			n := 0
			fl := workflow.Define("j", func(workflow.Ctx, string) (string, error) {
				n++
				return "", &badErr{which}
			}, workflow.JobRetry(policyFor(which)))
			noEscape(t, which, func() {
				_, err := workflow.RunInline(bg, fl, "x", workflow.WithErrors(codes))
				if err == nil || n != 2 {
					t.Fatalf("%v: %d tries", err, n)
				}
			})
		})
		// A flow's body after a call that succeeded: the run fails. A flow's body
		// has no retry policy, so no DelayFor.
		t.Run("flow/"+which, func(t *testing.T) {
			if which == "DelayFor" {
				t.Skip("a flow's body has no retry policy")
			}
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				if _, err := workflow.Do(ctx, "echo", rvAct{"echo", func(_ context.Context, in string) (string, error) { return in, nil }}, "x"); err != nil {
					return "", err
				}
				return "", &badErr{which}
			})
			noEscape(t, which, func() {
				_, err := workflow.RunInline(bg, fl, "x", workflow.WithErrors(codes))
				var re *workflow.RunError
				if !errors.As(err, &re) {
					t.Fatalf("%v", err)
				}
			})
		})
	}
}

func callOf(re *workflow.RunError) string {
	if re == nil {
		return ""
	}
	return re.Call
}
