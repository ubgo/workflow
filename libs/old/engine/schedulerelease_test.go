package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
)

// releasedIn is the input of a flow whose releases follow each other.
type releasedIn struct {
	ID string
	N  int
}

// releasedRenamed is that input after a tidy-up: another name, and the fields in another
// order. Its JSON is the same.
type releasedRenamed struct {
	N  int
	ID string
}

// release is a program that declares the schedule "nightly".
type release struct {
	what   string
	flow   workflow.Definition
	sched  workflow.ScheduleDef
	starts bool
}

// releases are programs that are deployed one after the other. The first five declare one
// schedule, and the others changed it and forgot its Revision.
func releases(name string) []release {
	v1 := workflow.Define(name, func(_ workflow.Ctx, v releasedIn) (int, error) { return v.N, nil })
	v2 := workflow.Define(name, func(_ workflow.Ctx, v releasedIn) (int, error) { return v.N, nil }, workflow.Version(2))
	renamed := workflow.Define(name, func(_ workflow.Ctx, v releasedRenamed) (int, error) { return v.N, nil })
	spec := cron.Spec{Expr: "0 3 * * *"}
	first := release{"the first release", v1, workflow.Schedule(v1, "nightly", spec, releasedIn{"x", 1}, workflow.Revision(1)), true}
	return []release{
		first,
		{"the same code again", v1, first.sched, true},
		{"a new version of the flow", v2, workflow.Schedule(v2, "nightly", spec, releasedIn{"x", 1}, workflow.Revision(1)), true},
		{"the first release, taken back", v1, first.sched, true},
		{"a new name of the input's type", renamed, workflow.Schedule(renamed, "nightly", spec, releasedRenamed{1, "x"}, workflow.Revision(1)), true},
		{"another input", v1, workflow.Schedule(v1, "nightly", spec, releasedIn{"x", 2}, workflow.Revision(1)), false},
		{"another time", v2, workflow.Schedule(v2, "nightly", cron.Spec{Expr: "0 4 * * *"}, releasedIn{"x", 1}, workflow.Revision(1)), false},
	}
}

// TestAScheduleOutlivesAReleaseThatDoesNotChangeIt: a deploy that raises the flow's version, or
// renames the Go type of its input, starts, and so does the one that takes it back.
func TestAScheduleOutlivesAReleaseThatDoesNotChangeIt(t *testing.T) {
	r := newFakeRig(t)
	ctx, eng := r.ctx, r.eng
	for _, rel := range releases("sch-release") {
		w := eng.Worker()
		if err := w.Register(rel.flow); err != nil {
			t.Fatal(err)
		}
		if err := w.Schedule(rel.sched); err != nil {
			t.Fatal(err)
		}
		ended, cancel := context.WithCancel(ctx)
		cancel() // Start saves the schedules before its loop sees that
		if err := w.Start(ended); errors.Is(err, context.Canceled) != rel.starts || errors.Is(err, workflow.ErrMisuse) == rel.starts {
			t.Errorf("%s: Start returned %v; want a start: %v", rel.what, err, rel.starts)
		}
	}
	rows, err := eng.Schedules(ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("%d schedules, %v; want 1", len(rows), err)
	}
	if d := rows[0].Def; string(d.Input) != `{"ID":"x","N":1}` || !strings.Contains(d.Writer, " v1 (") {
		t.Errorf("the schedule has the input %s of %s; want that of the release that wrote it", d.Input, d.Writer)
	}
}
