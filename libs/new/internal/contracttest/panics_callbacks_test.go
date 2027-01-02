package contracttest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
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

// An app callback that panics while the core reads a failed try's or a body's
// error (the error's Error, Unwrap, Is, As or Permanent, the codes table's
// match, the policy's DelayFor) fails that try or that body once, under its
// policy: no panic reaches the caller, no record is left running, and each
// try's After runs once.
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
				return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) {
					if n++; n == 1 {
						return "", &badErr{which}
					}
					return "paid", nil
				}), "x", workflow.Retry(policyFor(which)))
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
				return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) {
					n++
					return "", &badErr{which}
				}), "x", workflow.Retry(policyFor(which)))
			})
			h := workflow.Hook(workflow.Hooks{After: func(context.Context, workflow.CallInfo, workflow.CallResult) { afters++ }})
			noEscape(t, which, func() {
				st := journal.NewMemoryJournal()
				_, err := workflow.RunInline(bg, fl, "x", h, workflow.WithErrors(codes), workflow.Store(st), workflow.RunIDOf("r"))
				noneRunning(t, st)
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
				return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) {
					if n++; n == 1 {
						return "", &badErr{which}
					}
					return "paid", nil
				}), "x", workflow.Retry(policyFor(which)))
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
				st := journal.NewMemoryJournal()
				_, err := workflow.RunInline(bg, fl, "x", workflow.WithErrors(codes), workflow.Store(st), workflow.RunIDOf("r"))
				noneRunning(t, st)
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
				if _, err := workflow.Do(ctx, "echo", keyedAct("echo", func(_ context.Context, in string) (string, error) { return in, nil }), "x"); err != nil {
					return "", err
				}
				return "", &badErr{which}
			})
			noEscape(t, which, func() {
				st := journal.NewMemoryJournal()
				_, err := workflow.RunInline(bg, fl, "x", workflow.WithErrors(codes), workflow.Store(st), workflow.RunIDOf("r"))
				noneRunning(t, st)
				var re *workflow.RunError
				if !errors.As(err, &re) {
					t.Fatalf("%v", err)
				}
			})
		})
	}
}

// noneRunning fails when run r has ended and a record of it is left running.
func noneRunning(t *testing.T, st *journal.MemoryJournal) {
	t.Helper()
	v, err := st.View(bg, "r")
	if err != nil || v.Status != journal.RunFailed {
		t.Errorf("the run is %s, %v", v.Status, err)
	}
	for _, rec := range v.Records {
		if rec.Status == journal.StatusRunning {
			t.Errorf("%s is left running", rec.Key)
		}
	}
}

func callOf(re *workflow.RunError) string {
	if re == nil {
		return ""
	}
	return re.Call
}

// A try that failed asks whether the pass is stopping before it reads the
// clock, and its After gets its own error whatever the clock does.
func TestACancelledRunEndsCancelledWhenTheClockFails(t *testing.T) {
	for _, stop := range []bool{true, false} {
		st := journal.NewMemoryJournal()
		ctx, cancel := context.WithCancelCause(context.Background())
		down := false
		fl := workflow.Define("f", func(c workflow.Ctx, in string) (string, error) {
			return workflow.Do(c, "d", keyedAct("a", func(context.Context, string) (string, error) {
				if down = true; stop {
					cancel(workflow.ErrCancelled)
				}
				return "", errors.New("card declined")
			}), in)
		})
		b, err := st.Begin(ctx, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), Now: time.Unix(1000, 0)})
		if err != nil {
			t.Fatal(err)
		}
		var after []string
		res := fl.Pass(ctx, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Now: time.Unix(1000, 0),
			Clock: func(context.Context) (time.Time, error) {
				if down {
					return time.Time{}, errors.New("clock down")
				}
				return time.Unix(1000, 0), nil
			},
			Hooks: []journal.Hooks{{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
				after = append(after, r.Err.Error())
			}}}})
		cancel(nil)
		want := journal.PassLost // the store's clock failed: nothing is settled
		if stop {
			want = journal.PassCancelled
		}
		if res.End != want || len(after) != 1 || after[0] != "card declined" {
			t.Errorf("stopped %v: the pass ended %v (%v), the Afters saw %q", stop, res.End, res.Err, after)
		}
	}
}
