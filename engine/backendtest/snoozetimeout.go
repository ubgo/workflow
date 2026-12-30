package backendtest

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("settle/a-snooze-ends-at-the-timeout", snoozeEndsAtTheTimeout)
}

// snoozeEndsAtTheTimeout runs real flows on an engine: an action snoozes for two
// days, past the run's own Timeout of a day, or past that of the Call that waits
// for its run. The run is due at the deadline, not at the end of the snooze, and
// ends there cancelled; the action never runs again.
func snoozeEndsAtTheTimeout(t *testing.T, h Harness) {
	const day = 24 * time.Hour
	for _, bound := range []string{"run", "job", "call"} {
		t.Run(bound, func(t *testing.T) {
			f := newFixture(t, h)
			f.fake()
			var tries atomic.Int32
			quota := func(context.Context) (int, error) { tries.Add(1); return 0, workflow.Snooze(2 * day) }
			body := func(c workflow.Ctx, _ string) (int, error) { return workflow.Run(c, "quota", quota) }
			if bound == "job" {
				body = func(c workflow.Ctx, _ string) (int, error) { return quota(c) }
			}
			var opts []workflow.DefineOption
			if bound != "call" {
				opts = append(opts, workflow.Timeout(day))
			}
			snoozer := workflow.Define("snoozer", body, opts...)
			parent := workflow.Define("snooze-parent", func(c workflow.Ctx, in string) (int, error) {
				return workflow.Call(c, "child", snoozer, in, workflow.Timeout(day))
			})
			first, ends := snoozer, workflow.StatusCancelled
			if bound == "call" {
				f.need(backend.CapView)                     // the child is found in the parent's history
				first, ends = parent, workflow.StatusFailed // the Call fails, and the parent with it
			}
			ctx, cancel := context.WithTimeout(f.ctx, time.Minute)
			defer cancel()
			eng := engine.New(f.be, engine.Clock(f.clk), engine.Log(io.Discard))
			w := eng.Worker()
			f.no("register", w.Register(snoozer, parent))
			ended := make(chan struct{})
			go func() { defer close(ended); _ = w.Start(ctx) }()
			defer func() { cancel(); <-ended }()
			hd, err := first.Start(ctx, eng, "x")
			f.no("start", err)
			f.no("idle", eng.Idle(ctx))
			child := hd.Ref()
			if bound == "call" {
				v, err := history.Read(ctx, eng.Backend(), hd.Ref())
				f.no("export", err)
				child = workflow.RunRef{ID: v.Children[0].Run}
			}
			parked := journal.RunWaiting
			if bound == "job" {
				parked = f.get(child.ID).Status // a job between tries, whatever the store calls it
			}
			fk := f.clk.(*clock.Fake)
			fk.Advance(day - time.Second)
			f.no("idle", eng.Idle(ctx))
			f.status(child.ID, parked)
			fk.Advance(time.Second)
			f.no("idle", eng.Idle(ctx))
			f.status(hd.Ref().ID, ends)
			f.status(child.ID, workflow.StatusCancelled)
			fk.Advance(2 * day)
			f.no("idle", eng.Idle(ctx))
			if n := tries.Load(); n != 1 {
				t.Fatalf("the action ran %d times, want once: its snooze ends after the deadline", n)
			}
		})
	}
}
