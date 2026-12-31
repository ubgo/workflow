package enginetest_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
)

// runWorker starts w until the test ends.
func runWorker(t *testing.T, ctx context.Context, w *engine.Worker) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
}

// startWorker runs a worker of eng serving flows until the test ends or the
// returned stop is called.
func startWorker(t *testing.T, ctx context.Context, eng *engine.Engine, flows ...workflow.Definition) (stop func()) {
	t.Helper()
	w := eng.Worker()
	if err := w.Register(flows...); err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Start(wctx) }()
	var once atomic.Bool
	stop = func() {
		if once.Swap(true) {
			return
		}
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}
	t.Cleanup(stop)
	return stop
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
