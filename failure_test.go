package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ubgo/workflow"
)

// failed is what a reader of a failed run gets: the key of the failed call
// that ended it, its codes, and whether a call ended it at all.
type failed struct {
	call, code string
	fromCall   bool
}

func (f failed) String() string {
	return fmt.Sprintf("call %q code %q from call %v", f.call, f.code, f.fromCall)
}

// One failure reads the same on the live error, the RunError rebuilt from the
// journal and the Observer\x27s status notice, through %w wraps, and never from
// the error\x27s text (design 4.6, M4 sentry review 7).
func TestFailureFieldsMatch(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	fails := rvAct{"fails", func(context.Context, string) (string, error) { return "", workflow.Permanent(revA{1}) }}
	for name, tc := range map[string]struct {
		body func(ctx workflow.Ctx) error
		want failed
	}{
		"a failed call": {func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "charge", fails, "x")
			return err
		}, failed{"charge#0", "permanent+rev/a", true}},
		"a wrapped call error": {func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "charge", fails, "x")
			return fmt.Errorf("billing: %w", fmt.Errorf("charging: %w", err))
		}, failed{"charge#0", "permanent+rev/a", true}},
		"two calls joined": {func(ctx workflow.Ctx) error {
			_, a := workflow.Do(ctx, "charge", fails, "x")
			_, b := workflow.Do(ctx, "refund", fails, "x")
			return errors.Join(a, b)
		}, failed{"charge#0", "permanent+rev/a", true}},
		"the flow\x27s own error that reads like a call": {func(workflow.Ctx) error {
			return errors.New("invoice#4411: declined")
		}, failed{"", "", false}},
		"the flow\x27s own error after a call": {func(ctx workflow.Ctx) error {
			if _, err := workflow.Do(ctx, "charge", fails, "x"); err != nil {
				return workflow.Permanent(errors.New("charge#0: gave up"))
			}
			return nil
		}, failed{"", "permanent", false}},
		"a panic": {func(workflow.Ctx) error {
			panic("invoice#4411: boom")
		}, failed{"", "", false}},
	} {
		t.Run(name, func(t *testing.T) {
			var live failed
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
				err := tc.body(ctx)
				var ce *workflow.CallError
				live = failed{code: codes.Code(err), fromCall: errors.As(err, &ce)}
				if live.fromCall {
					live.call = ce.Call
				}
				return 0, err
			})
			var seen []failed
			_, err := workflow.RunInline(context.Background(), fl, 0, workflow.WithErrors(codes), workflow.Observe(func(o workflow.Observed) {
				if o.Status == workflow.StatusFailed {
					seen = append(seen, failed{o.Call, o.Code, o.FromCall()})
				}
			}))
			var re *workflow.RunError
			if !errors.As(err, &re) {
				t.Fatalf("%v", err)
			}
			if name != "a panic" && live != tc.want {
				t.Errorf("live: %v, want %v", live, tc.want)
			}
			rebuilt := failed{re.Call, re.Code, re.FromCall()}
			if name == "a panic" { // a panic has a built-in code of its own; it is no call
				tc.want.code = re.Code
			}
			if rebuilt != tc.want {
				t.Errorf("RunError: %v, want %v", rebuilt, tc.want)
			}
			if len(seen) != 1 || seen[0] != rebuilt {
				t.Errorf("observed %v, RunError %v", seen, rebuilt)
			}
			if s, ok := re.Err.(savedForm); !ok || s.CallKey() != re.Call || s.SavedCode() != re.Code {
				t.Errorf("the rebuilt error says call %q code %q", s.CallKey(), s.SavedCode())
			}
			if got := codes.Code(fmt.Errorf("again: %w", re.Err)); got != re.Code {
				t.Errorf("the rebuilt error wrapped again reads %q", got)
			}
		})
	}
}

// A child that a failed call ended keeps that key: the child\x27s RunError under
// the parent\x27s CallError reads the same as the child\x27s own end.
func TestChildFailureFieldsMatch(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	fails := rvAct{"fails", func(context.Context, string) (string, error) { return "", workflow.Permanent(revA{1}) }}
	child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Do(ctx, "charge", fails, "x")
		return 0, fmt.Errorf("child: %w", err)
	})
	var under *workflow.RunError
	parent := workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Call(ctx, "pay", child, 1)
		errors.As(err, &under)
		return 0, err
	})
	var own []failed
	_, err := workflow.RunInline(context.Background(), parent, 0, workflow.WithErrors(codes), workflow.Observe(func(o workflow.Observed) {
		if o.Status == workflow.StatusFailed && o.Flow == "child" {
			own = append(own, failed{o.Call, o.Code, o.FromCall()})
		}
	}))
	var re *workflow.RunError
	if !errors.As(err, &re) || re.Call != "pay#0" || !re.FromCall() {
		t.Fatalf("parent: %v (%+v)", err, re)
	}
	if under == nil {
		t.Fatal("no child RunError under the CallError")
	}
	got := failed{under.Call, under.Code, under.FromCall()}
	if want := (failed{"charge#0", "permanent+rev/a", true}); got != want {
		t.Errorf("child under the call: %v, want %v", got, want)
	}
	if len(own) != 1 || own[0] != got {
		t.Errorf("child's own ends %v, under the call %v", own, got)
	}
}

// An abandoned call\x27s code and key are fields too.
func TestAbandonedFields(t *testing.T) {
	h := newHost()
	h.outcome = workflow.Outcome{Status: workflow.StatusFailed, Error: "charge#0: abandoned", Code: "abandoned+permanent", Call: "charge#0", Codes: workflow.NewErrorCodes()}
	_, err := order.Attach(h, order.Key("k")).Result(bg)
	var re *workflow.RunError
	if !errors.As(err, &re) || re.Call != "charge#0" || re.Code != "abandoned+permanent" || !re.FromCall() {
		t.Fatalf("%v (%+v)", err, re)
	}
}
