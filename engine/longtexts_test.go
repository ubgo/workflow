package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// TestAnInterceptorsLongTextsAreRefused: what an interceptor puts on a start obeys the
// rules of workflow.Labels and workflow.Queue too, and no run is made.
func TestAnInterceptorsLongTextsAreRefused(t *testing.T) {
	long := strings.Repeat("x", 1001)
	for what, change := range map[string]func(*workflow.StartRequest){
		"a label":  func(q *workflow.StartRequest) { q.Labels = map[string]string{"url": long} },
		"a queue":  func(q *workflow.StartRequest) { q.Queue = long },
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
