package hosts_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// Many schedules of one minute with a jitter do not start at once: each tick's
// run is due at its own time within the jitter, the same time whoever fires the
// tick, and neither the tick's time, nor its key, nor the schedule's next tick
// moves (design 4.12).
func TestJitterSpreadsTheTicksOfManySchedules(t *testing.T) {
	const names, jitter = 200, 10 * time.Minute
	fl := workflow.Define("report", func(workflow.Ctx, string) (string, error) { return "", nil })
	var defs []workflow.ScheduleDef
	for i := range names {
		defs = append(defs, workflow.Schedule(fl, fmt.Sprintf("tenant-%d", i), cron.Spec{Expr: "0 * * * *"}, "", workflow.Jitter(jitter)))
	}
	tick := monday.Add(time.Hour)

	// fired is the due time of each schedule's run of two ticks, by its key, on an
	// engine and a backend of their own.
	fired := func(t *testing.T) map[string]time.Time {
		clk := clock.NewFake(monday)
		h := &engines{clk: clk}
		be := memory.New(memory.WithClock(clk))
		h.open = func(*testing.T) backend.Backend { return be }
		eng := h.engine(t)
		defer h.work(t, eng, []workflow.Definition{fl}, defs...)()
		idle := func() {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			if err := eng.Idle(ctx); err != nil {
				t.Fatal(err)
			}
		}
		idle()
		due := map[string]time.Time{}
		for _, at := range []time.Time{tick, tick.Add(time.Hour)} {
			clk.Set(at)
			idle()
			half := at.Add(jitter / 2)
			page, err := eng.Query(t.Context(), backend.RunQuery{Flow: fl.Name(), Statuses: []workflow.RunStatus{workflow.StatusQueued}, Limit: 1000})
			if err != nil {
				t.Fatal(err)
			}
			equal(t, "runs that wait for their time", len(page.Runs), names)
			early := 0
			for _, r := range page.Runs {
				if r.DueAt.Before(at) || !r.DueAt.Before(at.Add(jitter)) {
					t.Errorf("%s is due at %v, outside the jitter of the tick %v", r.Key, r.DueAt, at)
				}
				equal(t, "the tick of "+r.Key, r.Tick.UTC(), at)
				due[r.Key] = r.DueAt
				if !r.DueAt.After(half) {
					early++
				}
			}
			for _, d := range defs {
				if _, made := due[d.TickKey(at)]; !made {
					t.Errorf("no run under the key %s", d.TickKey(at))
				}
			}
			rows, err := eng.Schedules(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range rows {
				equal(t, "the next tick of "+r.Def.Name, r.Next.UTC(), at.Add(time.Hour))
			}
			clk.Set(half) // the runs due by now start, and no other
			idle()
			left, err := eng.Query(t.Context(), backend.RunQuery{Flow: fl.Name(), Statuses: []workflow.RunStatus{workflow.StatusQueued}, Limit: 1000})
			if err != nil {
				t.Fatal(err)
			}
			equal(t, "runs left at half the jitter", len(left.Runs), names-early)
			clk.Set(at.Add(jitter))
			idle()
		}
		return due
	}

	due := fired(t)
	for key, at := range fired(t) {
		if !due[key].Equal(at) {
			t.Errorf("%s is due at %v on one engine and at %v on another", key, due[key], at)
		}
	}
	// 200 runs over ten minutes: 20 in each on average, and none empty or crowded.
	perMinute := map[time.Duration]int{}
	moved := 0
	for _, d := range defs {
		first, second := due[d.TickKey(tick)].Sub(tick), due[d.TickKey(tick.Add(time.Hour))].Sub(tick.Add(time.Hour))
		perMinute[first.Truncate(time.Minute)]++
		if first != second {
			moved++
		}
	}
	for m := range 10 {
		if n := perMinute[time.Duration(m)*time.Minute]; n < 5 || n > 40 {
			t.Errorf("%d of %d runs are due in minute %d: %v", n, names, m, perMinute)
		}
	}
	equal(t, "schedules whose next tick has another delay", moved, names)
}
