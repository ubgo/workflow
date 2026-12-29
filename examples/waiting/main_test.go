package main

import (
	"bytes"
	"context"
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
