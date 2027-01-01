package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

func want(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("testdata/output.txt")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestRun(t *testing.T) {
	var b bytes.Buffer
	if err := run(t.Context(), &b); err != nil {
		t.Fatal(err)
	}
	if b.String() != want(t) {
		t.Fatalf("printed:\n%s\nwant:\n%s", &b, want(t))
	}
}

// The app before the move runs on the v0.2 library and prints the same.
func TestV02PrintsTheSame(t *testing.T) {
	cmd := exec.Command("go", "run", "./v02")
	cmd.Dir = "testdata" // a module of its own, on the last release of v0.2
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, err := cmd.CombinedOutput()
	if err != nil || string(out) != want(t) {
		t.Fatalf("printed (%v):\n%s\nwant:\n%s", err, out, want(t))
	}
}

// snippet:check
func TestFlows(t *testing.T) {
	order, refund := Order{"o-1", 900}, RefundRequest{"r-1", 900}
	yes := workflowtest.Answers(Decided, Decision{Approved: true, By: "maria"})
	no := workflowtest.Answers(Decided, Decision{By: "maria"})

	expect(t, "sent")(workflowtest.Check(t, Welcome(shop()), Customer{"alice@example.com"}))
	expect(t, "parcel-o-1")(workflowtest.Check(t, Checkout(shop()), order))
	expect(t, "re_1")(workflowtest.Check(t, Refund(shop()), refund, yes))
	expect(t, "refused by maria")(workflowtest.Check(t, Refund(shop()), refund, no))
	expect(t, "nobody answered")(workflowtest.Check(t, Refund(shop()), refund))
}

// snippet:end

func shop() *Shop { return &Shop{w: &bytes.Buffer{}} }

func expect(t *testing.T, want string) func(string, error) {
	return func(got string, err error) {
		t.Helper()
		if err != nil || got != want {
			t.Errorf("got %q, %v, want %q", got, err, want)
		}
	}
}

// What the page says behaves differently, as far as one process can show it.
func TestDifferences(t *testing.T) {
	busy := errors.New("busy")
	for _, c := range []struct {
		name  string
		opt   workflow.DefineOption
		err   error
		tries int
		took  time.Duration
	}{
		{"Retry does nothing for a job", workflow.Retry(workflow.RetryPolicy{Attempts: 3}), busy, 1, 0},
		{"Max is a delay, and refused alone", workflow.JobRetry(workflow.RetryPolicy{Max: 2}), busy, 0, 0},
		{"the delay doubles", workflow.JobRetry(workflow.RetryPolicy{Attempts: 4, Initial: time.Minute}), busy, 4, 7 * time.Minute},
		{"Max keeps it", workflow.JobRetry(workflow.RetryPolicy{Attempts: 4, Initial: time.Minute, Max: time.Minute}), busy, 4, 3 * time.Minute},
		{"a hundred snoozes", workflow.Version(1), workflow.Snooze(time.Minute), 101, 100 * time.Minute},
		{"RetryAfter needs a policy", workflow.Version(1), workflow.RetryAfter(time.Minute, busy), 1, 0},
		{"RetryAfter needs no DelayFor", workflow.JobRetry(workflow.RetryPolicy{Attempts: 2}), workflow.RetryAfter(time.Minute, busy), 2, time.Minute},
	} {
		start := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
		fake, tries := clock.NewFake(start), 0
		job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) { tries++; return "", c.err }, c.opt)
		_, err := workflow.RunInline(context.Background(), job, "", workflow.Clock(fake))
		if took := fake.Now().Sub(start); err == nil || tries != c.tries || took != c.took {
			t.Errorf("%s: %d tries in %s, %v", c.name, tries, took, err)
		}
	}
}

// OrTell tells the desk once when a call in the body has failed for good, and
// a whole-run Timeout ends the run without it.
func TestOrTell(t *testing.T) {
	var out bytes.Buffer
	s := &Shop{w: &out, busy: map[string]int{"courier": 9}}
	ship := Step[string, string]{name: "shop.ship", keyed: true, run: func(ctx context.Context, o string) (string, error) {
		key, _ := workflow.CallKey(ctx)
		return s.Ship(ctx, key, o, "ch_1")
	}}
	fl := workflow.Define("ship", OrTell(s, func(ctx workflow.Ctx, o string) (string, error) {
		return workflow.Do(ctx, "ship", ship, o)
	}), workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
	_, err := workflowtest.Check(t, fl, "o-1")
	if want := "  courier is busy\n  courier is busy\n  courier is busy\n  mail to desk@example.com: this went wrong: ship#0: courier is busy\n"; err == nil || out.String() != want {
		t.Fatalf("%v\n%s", err, &out)
	}

	// Somebody resets the run, and it fails again with the same words: the desk hears of that too.
	out.Reset()
	s.busy["courier"] = 9
	kept := []workflow.InlineOption{workflow.Clock(clock.NewFake(time.Now())), workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("o-2")}
	for i := range 2 {
		opts := kept
		if i > 0 {
			opts = append(opts, workflow.ResetFrom("ship#0"))
		}
		if _, err := workflow.RunInline(t.Context(), fl, "o-2", opts...); err == nil {
			t.Fatal("the courier is busy, and the run did not fail")
		}
	}
	if told := strings.Count(out.String(), "mail to desk@example.com"); told != 2 {
		t.Fatalf("it failed twice, and the desk was told %d time(s):\n%s", told, &out)
	}

	out.Reset()
	slow := workflow.Define("slow", OrTell(s, func(ctx workflow.Ctx, o string) (string, error) {
		return "", workflow.Sleep(ctx, "week", 7*24*time.Hour)
	}), workflow.Timeout(time.Hour))
	if _, err := workflow.RunInline(t.Context(), slow, "o-1", workflow.Clock(clock.NewFake(time.Now()))); !errors.Is(err, workflow.ErrCancelled) || out.Len() != 0 {
		t.Fatalf("%v\n%s", err, &out)
	}
}
