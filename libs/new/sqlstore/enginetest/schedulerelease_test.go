package enginetest_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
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
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := limited(t, time.Minute)
		eng := engine.New(e.Open(t, e.Loc(t)).Backend(), engine.Poll(20*time.Millisecond), engine.Node("release"))
		for _, rel := range releases("sch-release") {
			w := eng.Worker()
			if err := w.Register(rel.flow, atWork); err != nil {
				t.Fatal(err)
			}
			if err := w.Schedule(rel.sched); err != nil {
				t.Fatal(err)
			}
			if err := startsWork(ctx, eng, w); (err == nil) != rel.starts || errors.Is(err, workflow.ErrMisuse) == rel.starts {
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
	})
}

// atWork is a flow whose run ends once a worker takes runs, which is after it saved its schedules.
var atWork = workflow.Define("sch-release-probe", func(workflow.Ctx, string) (string, error) { return "", nil })

// startsWork starts the worker, stops it once it did a run, and returns the error of a
// worker that did not come so far.
func startsWork(ctx context.Context, eng *engine.Engine, w *engine.Worker) error {
	h, err := atWork.Start(ctx, eng, "")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ended := make(chan error, 1)
	go func() {
		ended <- w.Start(ctx)
		cancel()
	}()
	if _, err := h.Result(ctx); err != nil {
		return <-ended
	}
	cancel()
	<-ended
	return nil
}
