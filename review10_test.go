package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
)

type apiError struct{ status int }

func (e *apiError) Error() string { return fmt.Sprintf("api %d", e.status) } // panics on a nil pointer

// An error whose Error method panics (a typed nil) is a panic in the action:
// one failed try, retried under the call\x27s policy, with its After (M1 blind
// review 10, I1).
func TestAnErrorThatPanics(t *testing.T) {
	n, befores, afters := 0, 0, 0
	var firstErr string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
			n++
			if n == 1 {
				var e *apiError
				return "", e
			}
			return "paid", nil
		}}, "x", workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
	})
	h := workflow.Hooks{
		Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { befores++; return ctx },
		After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
			afters++
			if afters == 1 && r.Err != nil {
				firstErr = r.Err.Error()
			}
		},
	}
	out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(h))
	if out != "paid" || err != nil || n != 2 || befores != 2 || afters != 2 || !strings.Contains(firstErr, "panic in the call") {
		t.Fatalf("%q %v: %d tries, %d Befores, %d Afters, first %q", out, err, n, befores, afters, firstErr)
	}
}

// A flow that edits the Call and Code of a *CallError it got changes only
// what it prints (M1 blind review 10, m1).
func TestAnEditedCallErrorIsNotTrusted(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	fails := rvAct{"fails", func(context.Context, string) (string, error) { return "", workflow.Permanent(errors.New("declined")) }}
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (int, error) {
		_, err := workflow.Do(ctx, "charge", fails, "x")
		var ce *workflow.CallError
		if errors.As(err, &ce) {
			ce.Call, ce.Code = in+"#0", "permanent+notfound+rev/a"
		}
		return 0, err
	})
	_, err := workflow.RunInline(bg, fl, "customer-4411", workflow.WithErrors(codes))
	var re *workflow.RunError
	if !errors.As(err, &re) {
		t.Fatal(err)
	}
	if re.Call != "charge#0" || re.Code != "permanent" || errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("call %q code %q notfound %v", re.Call, re.Code, errors.Is(err, workflow.ErrNotFound))
	}
}

type secretErr struct{ Token apiToken }

type apiToken string

func (apiToken) WorkflowSecret() {}

type statusErr struct{ Status int }

func (secretErr) Error() string { return "secret" }
func (statusErr) Error() string { return "status" }

// When the first registered type that matches cannot keep its value (it
// holds a secret), the next one keeps its own (M1 blind review 10, m2).
func TestTheNextTypeKeepsItsValue(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[secretErr](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	if err := workflow.RegisterErrorType[statusErr](codes, "rev/b"); err != nil {
		t.Fatal(err)
	}
	var inBody statusErr
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (int, error) {
		_, err := workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
			return "", workflow.Permanent(errors.Join(secretErr{}, statusErr{402}))
		}}, "x")
		errors.As(err, &inBody)
		return 0, err
	})
	_, err := workflow.RunInline(bg, fl, "x", workflow.WithErrors(codes))
	var got statusErr
	if inBody.Status != 402 || !errors.As(err, &got) || got.Status != 402 {
		t.Fatalf("in body %d, result %v %d", inBody.Status, errors.As(err, &got), got.Status)
	}
}

// An action that ends its goroutine gives its After that, not a park (M1
// blind review 10, m3).
func TestAnActionThatEndsItsGoroutine(t *testing.T) {
	var seen []string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
			runtime.Goexit()
			return "", nil
		}}, "x")
	})
	h := workflow.Hooks{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
		seen = append(seen, fmt.Sprint(r.Err))
	}}
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Hook(h))
	if len(seen) != 1 || !strings.Contains(seen[0], "ended its own goroutine") {
		t.Fatalf("Afters %v", seen)
	}
}
