package enginetest_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
)

// launch starts w. stop cancels it, waits for its end and answers what Start
// answered, nil for the cancel; asked again it answers the same.
func launch(ctx context.Context, w *engine.Worker) (stop func() error) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	return sync.OnceValue(func() error {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			return err
		}
		return nil
	})
}

// runWorker runs w until the test ends or the returned stop is called. A worker
// that ends by an error fails the test.
func runWorker(t *testing.T, ctx context.Context, w *engine.Worker) (stop func()) {
	end := launch(ctx, w)
	stop = sync.OnceFunc(func() {
		if err := end(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return stop
}

// startWorker is runWorker for a new worker of eng that serves flows.
func startWorker(t *testing.T, ctx context.Context, eng *engine.Engine, flows ...workflow.Definition) (stop func()) {
	t.Helper()
	w := eng.Worker()
	if err := w.Register(flows...); err != nil {
		t.Fatal(err)
	}
	return runWorker(t, ctx, w)
}

// newClockWorker is a worker on a store whose claims and renewals are recorded.
func newClockWorker(t *testing.T, s *sqlstore.Store, flows []workflow.Definition, opts ...engine.Option) *skewWorker {
	be := &watched{Backend: s.Backend(), claims: map[journal.RunID][]time.Time{}, leaseEnd: map[journal.RunID]time.Time{}, told: &bell{}}
	eng := engine.New(be, append([]engine.Option{engine.Poll(20 * time.Millisecond)}, opts...)...)
	w := eng.Worker()
	if err := w.Register(flows...); err != nil {
		t.Fatal(err)
	}
	return &skewWorker{be: be, eng: eng, w: w}
}
