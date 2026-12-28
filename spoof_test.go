package workflow_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/ubgo/workflow"
)

// A CallError an app builds is the flow's own error: its key and codes are
// never trusted, on the live error or the rebuilt one, so app text such as an
// email never reaches RunError.Call, Observed.Call or a child's end (design
// 4.6, sentry final review).
func TestSpoofedCallError(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	const email = "customer-4411" // app text, as an email would be
	spoof := func(in string) error {
		return fmt.Errorf("charging: %w", &workflow.CallError{Message: in + "#0: declined"}) // the most an app can build: no key, no codes
	}
	if got := codes.Code(spoof(email)); got != "" {
		t.Fatalf("the live spoof reads code %q", got)
	}
	if errors.Is(spoof(email), workflow.ErrTimeout) {
		t.Fatal("the live spoof matches a built-in code")
	}
	child := workflow.Define("child", func(ctx workflow.Ctx, in string) (int, error) { return 0, spoof(in) })
	var under *workflow.RunError
	parent := workflow.Define("parent", func(ctx workflow.Ctx, in string) (int, error) {
		_, err := workflow.Call(ctx, "pay", child, in)
		errors.As(err, &under)
		return 0, err
	})
	for _, fl := range []workflow.Flow[string, int]{child, parent} {
		var seen []failed
		_, err := workflow.RunInline(bg, fl, email, workflow.WithErrors(codes), workflow.Observe(func(o workflow.Observed) {
			if o.Status == workflow.StatusFailed && o.Flow == "child" {
				seen = append(seen, failed{o.Call, o.Code, o.FromCall()})
			}
		}))
		var re *workflow.RunError
		if !errors.As(err, &re) {
			t.Fatalf("%s: %v", fl.Name(), err)
		}
		own := re
		if fl.Name() == "parent" {
			if re.Call != "pay#0" || !re.FromCall() {
				t.Errorf("parent: call %q", re.Call)
			}
			if under == nil {
				t.Fatal("no child RunError under the parent's call")
			}
			own = under
		}
		got := failed{own.Call, own.Code, own.FromCall()}
		if (got != failed{}) {
			t.Errorf("%s: the child reads %v, want the flow's own error", fl.Name(), got)
		}
		if len(seen) != 1 || seen[0] != (failed{}) {
			t.Errorf("%s: observed %v", fl.Name(), seen)
		}
		if s, ok := own.Err.(savedForm); !ok || s.CallKey() != "" || s.SavedCode() != "" {
			t.Errorf("%s: the rebuilt error carries %v", fl.Name(), own.Err)
		}
		var a revA
		if errors.As(own, &a) || codes.Code(fmt.Errorf("again: %w", own)) != "" {
			t.Errorf("%s: the rebuilt spoof matches a code", fl.Name())
		}
	}
}
