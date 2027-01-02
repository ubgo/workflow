package engine_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// TestAnInterceptorThatAnswersNothing: an interceptor answers no run and no error. When it
// did not call next, nothing started and Start says so. When it did, the start's own answer
// counts: the run it made, or that the key has one.
func TestAnInterceptorThatAnswersNothing(t *testing.T) {
	var late func() (workflow.RunRef, error)
	mode := "pass"
	quiet := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		switch mode {
		case "drop":
			late = func() (workflow.RunRef, error) { return next(ctx, q) }
			return workflow.RunRef{}, nil
		case "forget":
			_, _ = next(ctx, q)
			return workflow.RunRef{}, nil
		case "other":
			return workflow.RunRef{Flow: q.Flow, ID: "another"}, nil
		}
		return next(ctx, q)
	}
	pay := workflow.Define("quiet.pay", func(workflow.Ctx, int) (int, error) { return 1, nil })
	eng := engine.New(memory.New(), engine.InterceptStart(quiet))
	runs := func() int {
		t.Helper()
		p, err := eng.Query(t.Context(), backend.RunQuery{Flow: pay.Name()})
		if err != nil {
			t.Fatal(err)
		}
		return len(p.Runs)
	}
	start := func(how, key string) (workflow.RunID, error) {
		mode = how
		h, err := pay.Start(t.Context(), eng, 1, workflow.Key(key))
		return h.Ref().ID, err
	}

	first, err := start("pass", "a")
	if err != nil || first == "" || runs() != 1 {
		t.Fatalf("setting: a start that is passed on: run %q, %v, %d runs", first, err, runs())
	}
	if id, err := start("drop", "b"); !errors.Is(err, workflow.ErrMisuse) || id != "" || runs() != 1 {
		t.Errorf("next not called: run %q, %v, %d runs, want ErrMisuse and the first run alone", id, err, runs())
	}
	if ref, err := late(); !errors.Is(err, workflow.ErrMisuse) || runs() != 1 {
		t.Errorf("next called after Start returned: run %q, %v, %d runs, want ErrMisuse and no new run", ref.ID, err, runs())
	}
	if id, err := start("forget", "c"); err != nil || id == "" || id == first || runs() != 2 {
		t.Errorf("next called and its answer dropped: run %q, %v, %d runs, want the run it made", id, err, runs())
	}
	if id, err := start("forget", "a"); !errors.Is(err, workflow.ErrExists) || id != first || runs() != 2 {
		t.Errorf("the same with a key that has a run: run %q, %v, want %s and ErrExists", id, err, first)
	}
	if id, err := start("other", "d"); err != nil || id != "another" {
		t.Errorf("an interceptor that names another run: %q, %v, want that one", id, err)
	}
}
