package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

// TestOutput holds the program to output.txt, whose parts the page shows.
func TestOutput(t *testing.T) {
	var got bytes.Buffer
	if err := run(t.Context(), &got); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("output.txt")
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	for line := range strings.Lines(string(b)) {
		if !strings.HasPrefix(line, "# snippet:") {
			want.WriteString(line)
		}
	}
	if got.String() != want.String() {
		t.Fatalf("got:\n%s\nwant:\n%s", &got, &want)
	}
}

func TestCheck(t *testing.T) {
	yes, no := Decision{Approved: true, By: "bob"}, Decision{By: "bob"}
	for want, answers := range map[string][]Decision{"approved by bob": {yes}, "refused by bob": {no}, "nobody answered in time": nil} {
		out, err := workflowtest.Check(t, Approve, Expense{ID: "7"}, workflowtest.Answers(Approval, answers...))
		if err != nil || out != want {
			t.Errorf("got %q, %v, want %q", out, err, want)
		}
	}
}

// stopped is a clock that RunInline cannot move, like the real one.
type stopped struct{ clock.Clock }

// The reminder and the end stay on their dates, also when nothing ran for a
// while: the wait is as long as is left then, and not as long as was planned.
func TestTheDatesHoldAfterAnOutage(t *testing.T) {
	begin := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
	c := Contract{Customer: "acme", Ends: begin.AddDate(0, 0, 29)}
	for name, back := range map[string]time.Time{"in time": begin.AddDate(0, 0, 28), "after the end": c.Ends.AddDate(0, 0, 2)} {
		t.Run(name, func(t *testing.T) {
			opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
			if _, err := workflow.RunInline(t.Context(), Renewal(func() time.Time { return begin }), c, append(opts, workflow.Clock(stopped{clock.NewFake(begin)}))...); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatal(err)
			}
			clk := clock.NewFake(back)
			out, err := workflow.RunInline(t.Context(), Renewal(clk.Now), c, append(opts, workflow.Clock(clk))...)
			if err != nil || out != "ended" {
				t.Fatal(out, err)
			}
			want := c.Ends
			if back.After(want) {
				want = back
			}
			if late := clk.Now().Sub(want); late < 0 || late > time.Second {
				t.Fatalf("it ended at %s, want %s", clk.Now(), want)
			}
		})
	}
	out, err := workflowtest.Check(t, Renewal(func() time.Time { return begin }), c, workflowtest.Answers(Renewed, "ann"))
	if err != nil || out != "renewed by ann" {
		t.Fatal(out, err)
	}
}

// snippet:late
// Nobody sends the figures of January, and those of February come.
func TestTheFirstMonthIsMissing(t *testing.T) {
	figures := workflow.Answers(func(_ context.Context, asked workflow.Waiting) ([]byte, error) {
		if asked.Key == "figures#0" {
			return nil, workflow.ErrWaiting // no answer: this wait runs into its time limit
		}
		return json.Marshal(200)
	})
	out, err := workflowtest.Check(t, Report, []string{"jan", "feb"}, workflowtest.With(figures))
	if err != nil || out != "jan: missing. feb: 200. " {
		t.Fatalf("%q, %v", out, err)
	}
}

// snippet:end

// send keeps a signal for a run, as a host's Send does.
func send(t *testing.T, s journal.InlineStore, run workflow.RunID, signal, payload string) {
	t.Helper()
	if _, err := s.Deliver(t.Context(), run, journal.Record{ID: signal, Output: []byte(payload), Codec: journal.JSONCodec, At: time.Now()}); err != nil {
		t.Fatal(err)
	}
}

// A signal that comes before the flow waits for it is kept, and one no wait
// took goes on to the next generation.
func TestEarlySignalIsKept(t *testing.T) {
	var self = workflow.Ref[int, string]("early")
	early := workflow.Define("early", func(ctx workflow.Ctx, n int) (string, error) {
		if err := workflow.Sleep(ctx, "night", time.Hour); err != nil {
			return "", err
		}
		if n == 0 {
			return "", self.ContinueAsNew(ctx, 1)
		}
		d, err := workflow.Wait(ctx, "approval", Approval)
		return d.By, err
	}, workflow.Accepts(Approval))
	store := filestore.Dir(t.TempDir())
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("r")}
	if _, err := workflow.RunInline(t.Context(), early, 0, opts...); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	send(t, store, "r", "approval", `{"by":"bob"}`)
	out, err := workflow.RunInline(t.Context(), early, 0, append(opts, workflow.Clock(clock.NewFake(time.Now())))...)
	if err != nil || out != "bob" {
		t.Fatalf("%q, %v", out, err)
	}
}

// The warehouse ships on Sunday evening, twelve hours too late, and no worker
// ran until Monday. The money is not paid back.
func TestALateParcelIsNotRefunded(t *testing.T) {
	friday := time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC)
	for name, c := range map[string]struct {
		at   time.Time
		want string
	}{
		"in time":           {friday.Add(24 * time.Hour), "shipped as parcel-7"},
		"after the timeout": {friday.Add(60 * time.Hour), "shipped as parcel-7"},
		"never":             {time.Time{}, "not shipped, paid back"},
	} {
		t.Run(name, func(t *testing.T) {
			deliver := Deliver(provider{"card.charge"}, provider{"card.refund"})
			store := filestore.Dir(t.TempDir())
			opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("r")}
			if _, err := workflow.RunInline(t.Context(), deliver, "order-42", append(opts, workflow.Clock(stopped{clock.NewFake(friday)}))...); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatal(err)
			}
			if !c.at.IsZero() {
				kept := journal.Record{ID: "shipped", Output: []byte(`"parcel-7"`), Codec: journal.JSONCodec, At: c.at}
				if _, err := store.Deliver(t.Context(), "r", kept); err != nil {
					t.Fatal(err)
				}
			}
			monday := clock.NewFake(friday.Add(72 * time.Hour))
			out, err := workflow.RunInline(t.Context(), deliver, "order-42", append(opts, workflow.Clock(monday))...)
			if err != nil || out != c.want {
				t.Fatalf("%q, %v, want %q", out, err, c.want)
			}
		})
	}
}

// With SinceReached a second answer to January never counts for February.
func TestSinceReached(t *testing.T) {
	store := filestore.Dir(t.TempDir())
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("q1")}
	months := []string{"jan", "feb"}
	if _, err := workflow.RunInline(t.Context(), Report, months, opts...); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	send(t, store, "q1", "figures", "100")
	send(t, store, "q1", "figures", "90")
	out, err := workflow.RunInline(t.Context(), Report, months, append(opts, workflow.Clock(clock.NewFake(time.Now().Add(time.Minute))))...)
	if err != nil || out != "jan: 100. feb: missing. " {
		t.Fatalf("%q, %v", out, err)
	}
}

// A wait stops the function: a defer runs at every stop, the lines after the
// wait only once there is an answer.
func TestDefersRunAtEveryStop(t *testing.T) {
	var log []string
	fl := workflow.Define("defers", func(ctx workflow.Ctx, _ int) (string, error) {
		defer func() { log = append(log, "defer") }()
		d, err := workflow.Wait(ctx, "approval", Approval)
		log = append(log, "after")
		return d.By, err
	}, workflow.Accepts(Approval))
	opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
	_, _ = workflow.RunInline(context.Background(), fl, 0, opts...)
	if got := strings.Join(log, " "); got != "defer" {
		t.Fatal(got)
	}
	_, _ = workflow.RunInline(context.Background(), fl, 0, append(opts, bob(&bytes.Buffer{}))...)
	if got := strings.Join(log, " "); got != "defer defer after defer" {
		t.Fatal(got)
	}
}
