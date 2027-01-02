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

// oddCreate is a memory backend whose Create asks odd first.
type oddCreate struct {
	*memory.Backend
	odd func() error
}

func (o *oddCreate) Create(ctx context.Context, rs ...backend.NewRun) ([]backend.Created, error) {
	if err := o.odd(); err != nil {
		return nil, err
	}
	return o.Backend.Create(ctx, rs...)
}

// TestAnInterceptorThatDropsWhatNextDid: an interceptor answers nothing while next is still
// under way on another goroutine, after next said that the start was skipped, and after it
// recovered a panic of next. Start says what became of the run each time, and no success
// without one.
func TestAnInterceptorThatDropsWhatNextDid(t *testing.T) {
	pay := workflow.Define("quiet.drop", func(workflow.Ctx, int) (int, error) { return 1, nil })
	start := func(odd func() error, f workflow.StartInterceptor) (string, error) {
		be := &oddCreate{Backend: memory.New(), odd: odd}
		h, err := pay.Start(t.Context(), engine.New(be, engine.InterceptStart(f)), 1)
		return string(h.Ref().ID), err
	}

	entered, let := make(chan struct{}), make(chan struct{})
	id, err := start(func() error { close(entered); <-let; return nil },
		func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
			go func() { _, _ = next(ctx, q) }()
			<-entered
			time.AfterFunc(50*time.Millisecond, func() { close(let) }) // Start waits for next by then
			return workflow.RunRef{}, nil
		})
	if err != nil || id == "" {
		t.Errorf("next under way: run %q, %v, want the run it made", id, err)
	}

	id, err = start(func() error { return workflow.ErrSkipped },
		func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
			_, _ = next(ctx, q)
			return workflow.RunRef{}, nil
		})
	if !errors.Is(err, workflow.ErrSkipped) || id != "" {
		t.Errorf("a skipped start: run %q, %v, want ErrSkipped", id, err)
	}

	id, err = start(func() error { panic("a bug of the store") },
		func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
			defer func() { _ = recover() }()
			return next(ctx, q)
		})
	if err == nil || !strings.Contains(err.Error(), "the start panicked") || id != "" {
		t.Errorf("a panic of next that the interceptor recovered: run %q, %v, want an error that says so", id, err)
	}
}
