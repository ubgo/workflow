package reference_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/examples/reference"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/workflowtest"
)

// monday is when each test begins, at noon in UTC.
var monday = time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC)

// host is an engine with one worker, on a clock the test moves.
type host struct {
	eng *engine.Engine
	clk *clock.Fake
}

// onHosts runs fn once on each backend: memory, SQLite in a file and, when
// WFTEST_PG_DSN is set, Postgres.
func onHosts(t *testing.T, fn func(t *testing.T, open func(defs []workflow.Definition, schedules ...workflow.ScheduleDef) host)) {
	backends := map[string]func(t *testing.T, clk clock.Clock) backend.Backend{
		"memory": func(_ *testing.T, clk clock.Clock) backend.Backend { return memory.New(memory.WithClock(clk)) },
	}
	for _, e := range enginetest.Engines() {
		backends[e.Name] = func(t *testing.T, clk clock.Clock) backend.Backend {
			return e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()
		}
	}
	for name, backend := range backends {
		t.Run(name, func(t *testing.T) {
			if name == "postgres" {
				enginetest.PostgresDSN(t)
			}
			t.Parallel()
			fn(t, func(defs []workflow.Definition, schedules ...workflow.ScheduleDef) host {
				h := host{clk: clock.NewFake(monday)}
				h.eng = engine.New(backend(t, h.clk), engine.Clock(h.clk), engine.Errors(reference.Errors))
				w := h.eng.Worker(engine.Slots(64))
				if err := errors.Join(w.Register(defs...), w.Schedule(schedules...)); err != nil {
					t.Fatal(err)
				}
				ctx, stop := context.WithCancel(context.Background())
				ended := make(chan error, 1)
				go func() { ended <- w.Start(ctx) }()
				t.Cleanup(func() {
					stop()
					if err := <-ended; err != nil && !errors.Is(err, context.Canceled) {
						t.Errorf("the worker stopped: %v", err)
					}
				})
				return h
			})
		})
	}
}

// finish drives a run to its end: it gives each wait its next answer, and
// where there is none it moves the clock to the next thing that is due.
func (h host) finish(t *testing.T, ref workflow.RunRef, answers []answer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for range 200 {
		if err := h.eng.Idle(ctx); err != nil {
			t.Fatal(err)
		}
		info, err := h.eng.Info(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		if info.Status != workflow.StatusWaiting && info.Status != workflow.StatusQueued {
			return
		}
		if len(answers) > 0 && info.WaitingFor == "signal "+answers[0].signal {
			if err := answers[0].send(ctx, h.eng, ref); err != nil {
				t.Fatal(err)
			}
			answers = answers[1:]
			continue
		}
		page, err := h.eng.Query(ctx, backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusWaiting, workflow.StatusQueued}, Limit: 1000})
		if err != nil {
			t.Fatal(err)
		}
		var due time.Time
		for _, r := range page.Runs {
			if !r.DueAt.IsZero() && (due.IsZero() || r.DueAt.Before(due)) {
				due = r.DueAt
			}
		}
		if due.IsZero() {
			t.Fatalf("the run waits for %q, and nothing will wake it", info.WaitingFor)
		}
		h.clk.Set(due.Add(time.Millisecond))
	}
	t.Fatal("the run did not end")
}

// replays holds the history the engine saved to the code that made it, over
// JSON as an export of production would be. A run that continued as new is
// held to its last generation: an ended one is exported without its input.
func (h host) replays(t *testing.T, ref workflow.RunRef, defs []workflow.Definition) {
	t.Helper()
	view, err := history.Read(t.Context(), h.eng.Backend(), ref)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	var saved workflowtest.History
	if err := json.Unmarshal(b, &saved); err != nil {
		t.Fatal(err)
	}
	for _, d := range workflowtest.Replay(t.Context(), defs, []workflowtest.History{saved}, workflowtest.Errors(reference.Errors)) {
		t.Errorf("the history the engine saved: %s", d)
	}
}

// answer is one signal somebody sends while a run waits for it.
type answer struct {
	signal string
	check  workflowtest.CheckOption
	send   func(ctx context.Context, h workflow.Host, ref workflow.RunRef) error
}

func answers[T any](sig workflow.Signal[T], values ...T) []answer {
	var out []answer
	for _, v := range values {
		out = append(out, answer{sig.Name(), workflowtest.Answers(sig, v), func(ctx context.Context, h workflow.Host, ref workflow.RunRef) error {
			return workflow.Send(ctx, h, ref, sig, v)
		}})
	}
	return out
}

// tokyo is a zone whose day is not the day in UTC at two in the morning.
func tokyo(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Tokyo")
	if err != nil {
		t.Skip(err)
	}
	return loc
}
