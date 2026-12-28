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

// Hooks (design 4.4): the core runs each try itself, once; a Before may derive
// the try's ctx or refuse it, an After only watches.

var errNoAccess = errors.New("no access")

// A Before that refuses a try runs nothing; the try is saved as failed, and
// its error matches ErrRefused and the hook's error, on every pass.
func TestBeforeThatRefusesATry(t *testing.T) {
	ran := 0
	var seen []workflow.CallResult
	h := workflow.Hooks{
		Before: func(ctx context.Context, c workflow.CallInfo) (context.Context, error) {
			if c.Action == "charge" {
				return nil, workflow.Permanent(errNoAccess)
			}
			return nil, nil
		},
		After: func(_ context.Context, c workflow.CallInfo, r workflow.CallResult) {
			if c.Kind == journal.KindDo {
				seen = append(seen, r)
			}
		},
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) { ran++; return "ok", nil }}, "x")
	})
	st := journal.NewMemoryJournal()
	_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Hook(h))
	if ran != 0 || !errors.Is(err, workflow.ErrRefused) {
		t.Fatalf("a refused charge ran %d times, %v", ran, err)
	}
	v, _ := st.View(bg, "r")
	if r := v.Records[0]; r.Status != journal.StatusFailed || r.Err == nil || !strings.Contains(r.Err.Code, "refused") {
		t.Fatalf("saved %s %+v", r.Status, r.Err)
	}
	if len(seen) != 1 || !errors.Is(seen[0].Err, workflow.ErrRefused) || !errors.Is(seen[0].Err, errNoAccess) {
		t.Fatalf("After saw %+v", seen)
	}
	_, err = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")) // read back from the journal
	if ran != 0 || !errors.Is(err, workflow.ErrRefused) {
		t.Fatalf("on a later pass: ran %d, %v", ran, err)
	}
}

// A Before that snoozes holds the try; it runs once the snooze is over.
func TestBeforeThatSnoozes(t *testing.T) {
	ran, asked := 0, 0
	h := workflow.Hooks{Before: func(ctx context.Context, c workflow.CallInfo) (context.Context, error) {
		if c.Kind != journal.KindDo {
			return ctx, nil
		}
		if asked++; asked == 1 {
			return nil, workflow.Snooze(time.Minute)
		}
		return ctx, nil
	}}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) { ran++; return "ok", nil }}, "x")
	})
	out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(h), workflow.Clock(clock.NewFake(rvT0)))
	if out != "ok" || err != nil || ran != 1 || asked != 2 {
		t.Fatalf("%q %v: ran %d, asked %d", out, err, ran, asked)
	}
}

type hookKey struct{}

// The ctx a Before derives reaches the action; one that is not derived from
// the ctx it got is a misuse, and the action never runs.
func TestBeforeThatDerivesTheCtx(t *testing.T) {
	var got any
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(c context.Context, in string) (string, error) {
			got = c.Value(hookKey{})
			return in, nil
		}}, "x")
	})
	derive := workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) (context.Context, error) {
		return context.WithValue(ctx, hookKey{}, "trace-1"), nil
	}}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(derive)); out != "x" || err != nil || got != "trace-1" {
		t.Fatalf("%q %v, the action got %v", out, err, got)
	}
	got = nil
	other := workflow.Hooks{Before: func(context.Context, workflow.CallInfo) (context.Context, error) {
		return context.WithValue(context.Background(), hookKey{}, "lost"), nil
	}}
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Hook(other)); !errors.Is(err, workflow.ErrMisuse) || got != nil {
		t.Fatalf("a ctx not derived from the try's: %v, the action got %v", err, got)
	}
}

// Afters run in reverse, after the result is saved, and see a body that
// parked.
func TestAfterSeesHowATryEnded(t *testing.T) {
	var order []string
	var body []workflow.CallResult
	hook := func(name string) workflow.Hooks {
		return workflow.Hooks{
			Before: func(ctx context.Context, c workflow.CallInfo) (context.Context, error) {
				order = append(order, "before "+name)
				return ctx, nil
			},
			After: func(_ context.Context, c workflow.CallInfo, r workflow.CallResult) {
				order = append(order, "after "+name)
				if c.Kind == journal.KindBody && name == "a" {
					body = append(body, r)
				}
			},
		}
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		if err := workflow.Sleep(ctx, "cool", time.Hour); err != nil {
			return "", err
		}
		return "done", nil
	})
	out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(hook("a")), workflow.Hook(hook("b")), workflow.Clock(clock.NewFake(rvT0)))
	if out != "done" || err != nil {
		t.Fatalf("%q %v", out, err)
	}
	if got := strings.Join(order, ","); got != "before a,before b,after b,after a" {
		t.Fatalf("order %s", got)
	}
	if len(body) != 1 || !body[0].Parked || body[0].Err != nil {
		t.Fatalf("the body's After saw %+v", body)
	}
}

// An Observer that changes the record it got changes nothing saved (review 6,
// I2).
func TestObserverThatChangesWhatItGot(t *testing.T) {
	obs := workflow.Observe(func(o workflow.Observed) {
		for i := range o.Record.Output {
			o.Record.Output[i] = 'X'
		}
		for i := range o.Record.Canon {
			o.Record.Canon[i] = 'X'
		}
	})
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(_ context.Context, in string) (string, error) { return in + "!", nil }}, "x")
	})
	st := journal.NewMemoryJournal()
	out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), obs)
	if out != "x!" || err != nil {
		t.Fatalf("%q %v", out, err)
	}
	v, _ := st.View(bg, "r")
	if r := v.Records[0]; strings.Contains(string(r.Output), "XX") || strings.Contains(string(r.Canon), "XX") {
		t.Fatalf("saved output %q, canon %q", r.Output, r.Canon)
	}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")); out != "x!" || err != nil {
		t.Fatalf("read back %q %v", out, err)
	}
}

// An Answers that drives the run to its end itself leaves the outer RunInline
// with the run's outcome, not ErrRunEnded (review 6, m2).
func TestAnswersThatDrivesTheRun(t *testing.T) {
	sig := workflow.NewSignal[string]("go")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "w", sig) }, workflow.Accepts(sig))
	st := journal.NewMemoryJournal()
	drive := workflow.Answers(func(ctx context.Context, w workflow.Waiting) ([]byte, error) {
		out, err := workflow.RunInline(ctx, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), answerYes)
		if out != "y" || err != nil {
			t.Errorf("the inner RunInline: %q %v", out, err)
		}
		return []byte(`"z"`), nil
	})
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), drive); out != "y" || err != nil {
		t.Fatalf("%q %v", out, err)
	}
}
