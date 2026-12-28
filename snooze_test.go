package workflow_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// A snoozed try is no failed one: its saved error carries the built-in code
// snooze, live and rebuilt alike, an After sees Snoozed, and an Observer sees
// the record\x27s status snooze. A failed try has neither (design 4.6, otel port).
func TestSnoozeIsNoFailure(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if got := codes.Code(workflow.Snooze(time.Minute)); got != "snooze" {
		t.Fatalf("a live Snooze reads %q", got)
	}
	n := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "a", rvAct{"a", func(context.Context, string) (string, error) {
			n++
			switch n {
			case 1:
				return "", workflow.Snooze(time.Minute)
			case 2:
				return "", errors.New("down")
			}
			return in, nil
		}}, "x", workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second}))
	})
	type seen struct {
		snoozed bool
		code    string
	}
	var afters []seen
	var statuses []string
	h := workflow.Hooks{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
		afters = append(afters, seen{r.Snoozed, codes.Code(r.Err)})
		if s, ok := r.Err.(savedForm); ok && s.SavedCode() != codes.Code(r.Err) {
			t.Errorf("saved %q, rebuilt %q", s.SavedCode(), codes.Code(r.Err))
		}
	}}
	out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(h), workflow.WithErrors(codes), workflow.Clock(clock.NewFake(rvT0)), workflow.Observe(func(o workflow.Observed) {
		if o.Record.Key == "a#0" {
			statuses = append(statuses, string(o.Record.Status))
		}
	}))
	if out != "x" || err != nil {
		t.Fatalf("%q %v", out, err)
	}
	want := []seen{{true, "snooze"}, {false, ""}, {false, ""}}
	if len(afters) != len(want) {
		t.Fatalf("Afters %v, want %v", afters, want)
	}
	for i := range want {
		if afters[i] != want[i] {
			t.Errorf("try %d: %+v, want %+v", i, afters[i], want[i])
		}
	}
	if !strings.Contains(strings.Join(statuses, ","), string(journal.StatusSnooze)) || !strings.Contains(strings.Join(statuses, ","), string(journal.StatusRetry)) {
		t.Errorf("record statuses %v", statuses)
	}
}
