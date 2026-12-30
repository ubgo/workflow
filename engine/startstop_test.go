package engine_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

var (
	errDeploy = errors.New("a deploy stops this process")
	errDriver = errors.New("write tcp: i/o timeout")
)

// cutClock is a store whose first read of the clock is cut off by the stop and
// answers as a driver may: with a timeout of its own, not with the ctx's error.
type cutClock struct {
	*memory.Backend
	stop context.CancelCauseFunc
}

func (b *cutClock) Now(ctx context.Context) (time.Time, error) {
	b.stop(errDeploy)
	<-ctx.Done()
	return time.Time{}, errDriver
}

// A worker stopped while it still starts says what stopped it, as one stopped
// later does: a host that stops early reads no failure.
func TestAStopDuringTheStartNamesItsCause(t *testing.T) {
	ctx, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	w := engine.New(&cutClock{memory.New(), stop}).Worker()
	if err := w.Register(workflow.Define("stopped", func(workflow.Ctx, in) (int, error) { return 1, nil })); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(ctx); !errors.Is(err, errDeploy) || !errors.Is(err, errDriver) {
		t.Errorf("Start: %v, want the stop's cause and the store's error", err)
	}
}
