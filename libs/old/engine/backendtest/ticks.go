package backendtest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var tickCases = []testCase{
	{"ticks/the-run-of-a-schedule-ends", ticksRun},
}

// ticksRun runs an engine on the backend as it is, and on the same backend with
// schedules as its one ability. The run of a tick that came due ends, and so does
// that of a schedule a person triggered.
func ticksRun(t *testing.T, h Harness) {
	for name, only := range map[string]bool{"with all it has": false, "with schedules alone": true} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, h)
			sc, be := f.scheduler(), f.be
			if only {
				be = struct {
					backend.Backend
					backend.Scheduler
				}{f.be, sc}
			}
			fl := workflow.Define("report", func(workflow.Ctx, int) (int, error) { return 1, nil })
			done := make(chan workflow.RunID, 10)
			eng := engine.New(be, engine.Poll(5*time.Millisecond), engine.Observe(func(o journal.Observed) {
				if o.Status == journal.RunDone {
					select {
					case done <- o.Run:
					default:
					}
				}
			}))
			ends := func(what string) workflow.RunID {
				t.Helper()
				select {
				case id := <-done:
					return id
				case <-time.After(20 * time.Second):
					t.Fatalf("the run of %s did not end", what)
					return ""
				}
			}
			f.noErr("put", eng.PutSchedule(f.ctx, workflow.Schedule(fl, "hourly", cron.Spec{Expr: "0 * * * *"}, 1)))
			f.wait(time.Hour + time.Second)
			ctx, cancel := context.WithCancel(f.ctx)
			w := eng.Worker()
			f.noErr("register", w.Register(fl))
			ended := make(chan struct{})
			go func() { defer close(ended); _ = w.Start(ctx) }()
			defer func() { cancel(); <-ended }()
			if r := f.get(ends("the tick")); r.Flow != "report" || r.Tick.IsZero() {
				t.Fatalf("the run that ended is %+v, want one of a tick of report", r)
			}
			f.wait(time.Minute) // the time of a trigger is another than that of the tick
			ref, err := eng.TriggerSchedule(f.ctx, "report", "hourly")
			f.noErr("trigger", err)
			if id := ends("the trigger"); id != ref.ID {
				t.Fatalf("run %s ended, want the triggered %s", id, ref.ID)
			}
		})
	}
}
