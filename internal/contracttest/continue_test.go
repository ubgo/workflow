package contracttest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A second ContinueAsNew in a deferred function does not replace the first.
func TestASecondContinueInADefer(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n > 0 {
			return n, nil
		}
		defer func() { _ = workflow.Ref[int, int]("f").ContinueAsNew(ctx, 99) }()
		return 0, workflow.Ref[int, int]("f").ContinueAsNew(ctx, 1)
	})
	out, err := workflow.RunInline(bg, fl, 0)
	if out != 1 {
		t.Fatalf("the generation continues with %d, %v", out, err)
	}
}

// The Observer sees "continued".
func TestAnObserverSeesContinued(t *testing.T) {
	var got []string
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n > 0 {
			return n, nil
		}
		return 0, workflow.Ref[int, int]("f").ContinueAsNew(ctx, 1)
	})
	_, _ = workflow.RunInline(bg, fl, 0, workflow.Observe(func(o workflow.Observed) { got = append(got, string(o.Status)) }))
	if !strings.Contains(fmt.Sprint(got), "continued") {
		t.Fatalf("statuses %v", got)
	}
}

// The continued event names both generations, and what follows names the new one.
func TestContinuedNamesBothGenerations(t *testing.T) {
	var from, to, next string
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n > 0 {
			return n, nil
		}
		return 0, workflow.Ref[int, int]("f").ContinueAsNew(ctx, 1)
	})
	if _, err := workflow.RunInline(bg, fl, 0, workflow.Observe(func(o workflow.Observed) {
		if o.Status == journal.RunContinued {
			from, to = o.Instance, o.Next
		} else if to != "" && next == "" {
			next = o.Instance
		}
	})); err != nil {
		t.Fatal(err)
	}
	if from == "" || to == "" || from == to || next != to {
		t.Fatalf("from %q to %q, then %q", from, to, next)
	}
}
