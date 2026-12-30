package main

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/workflowtest"
)

// TestOutput holds the program to output.txt, whose parts the pages show.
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

// The histories the tool saves pass the check with the flows they were saved
// for, a done run of a version without a live one among them.
func TestSavedHistoriesPassTheCheck(t *testing.T) {
	clk := clock.NewFake(monday)
	eng := engine.New(memory.New(), engine.Clock(clk))
	stop, err := work(t.Context(), eng)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	for _, r := range []struct {
		fl   workflow.Flow[string, string]
		name string
	}{{reports(1), "acme"}, {reports(2), "globex"}} {
		started, err := r.fl.Start(t.Context(), eng, r.name)
		if err == nil && r.name == "globex" {
			err = workflow.Send(t.Context(), eng, started.Ref(), Approved, "maria")
		}
		if err == nil {
			err = eng.Idle(t.Context())
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	if n, err := save(t.Context(), eng, dir); n != 2 || err != nil {
		t.Fatalf("%d histories, %v; want the waiting run of version 1 and the done one of version 2", n, err)
	}
	// snippet:gate
	workflowtest.ReplayDir(t, dir, Flows())
	// snippet:end
}
