package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
)

// TestAnInterceptorsBadTextsAreRefused: what an interceptor puts on a start obeys the
// rules of workflow.Labels and workflow.Queue too, and no run is made.
func TestAnInterceptorsBadTextsAreRefused(t *testing.T) {
	long := strings.Repeat("x", 1001)
	for what, change := range map[string]func(*workflow.StartRequest){
		"a label":  func(q *workflow.StartRequest) { q.Labels = map[string]string{"url": long} },
		"a queue":  func(q *workflow.StartRequest) { q.Queue = long },
		"a time":   func(q *workflow.StartRequest) { q.At = time.Unix(1<<40, 0) },
		"a source": func(q *workflow.StartRequest) { q.Source = "a\x00b" },
	} {
		t.Run(what, func(t *testing.T) {
			r := newRig(t, engine.InterceptStart(func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
				change(&q)
				return next(ctx, q)
			}))
			fl := workflow.Define("lt", func(workflow.Ctx, in) (out, error) { return out{}, nil })
			_, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("a"))
			if !errors.Is(err, workflow.ErrMisuse) {
				t.Fatalf("the start answered %v, want ErrMisuse", err)
			}
			if _, err := fl.Attach(r.eng, fl.Key("a")).Info(r.ctx); !errors.Is(err, workflow.ErrNotFound) {
				t.Fatalf("the run is there: %v", err)
			}
		})
	}
}

// TestNamesNoRunCanHaveAreRefused: the name of a worker, a limit key and a pause's target
// obey the rules of a run's own, on every backend, and nothing is written.
func TestNamesNoRunCanHaveAreRefused(t *testing.T) {
	long, zero := strings.Repeat("x", 129), "a\x00b"
	for _, bad := range []string{long, zero, "\xff"} {
		r := newRig(t, engine.Node(bad))
		w := r.eng.Worker()
		if err := w.Register(workflow.Define("named", func(workflow.Ctx, in) (out, error) { return out{}, nil })); err != nil {
			t.Fatal(err)
		}
		if err := w.Start(r.ctx); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("a worker named %.10q: %v, want ErrMisuse", bad, err)
		}
		for _, target := range []backend.PauseTarget{{Queue: bad}, {Flow: bad}} {
			if err := r.eng.Pause(r.ctx, target); !errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("a pause of %.30q: %v, want ErrMisuse", target, err)
			}
		}
		if got, err := r.eng.Paused(r.ctx); err != nil || len(got) != 0 {
			t.Errorf("paused: %v, %v; want nothing", got, err)
		}
		if err := r.eng.SetLimit(r.ctx, bad, backend.MaxRuns(1)); errors.Is(err, workflow.ErrMisuse) == (bad == long) {
			t.Errorf("a limit key %.10q: %v", bad, err) // it may be long: a store finds it by its hash
		}
	}
}
