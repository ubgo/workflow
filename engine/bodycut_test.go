package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// gaveBacks keeps the give-backs a backend was sent.
type gaveBacks struct {
	backend.Backend
	sent chan journal.Settlement
}

func (g gaveBacks) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	if set.Abandon {
		g.sent <- set
	}
	return g.Backend.Settle(ctx, l, set)
}

// A worker that gives a job back after its body began says so, also when the
// body read its key: exactly one of BodyKeyed and BodyUnsure.
func TestAStoppedWorkerSaysWhatBodyItLeft(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		r := newRig(t)
		be := gaveBacks{r.be, make(chan journal.Settlement, 8)}
		entered := make(chan struct{}, 8)
		job := workflow.Define("left", func(ctx workflow.Ctx, _ string) (string, error) {
			if keyed {
				workflow.CallKey(ctx)
			}
			entered <- struct{}{}
			<-ctx.Done()
			return "", ctx.Err()
		})
		eng := engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.GiveBackDelay(time.Hour), engine.Grace(50*time.Millisecond))
		w := eng.Worker()
		if err := w.Register(job); err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(r.ctx)
		done := make(chan error, 1)
		go func() { done <- w.Start(ctx) }()
		if _, err := job.Start(r.ctx, eng, "x"); err != nil {
			t.Fatal(err)
		}
		recv(t, entered, "the body")
		stop()
		set := recv(t, be.sent, "the give-back")
		_ = stopped(t, done)
		if set.BodyKeyed != keyed || set.BodyUnsure == keyed || set.Unbegun {
			t.Errorf("it read its key %v: %+v", keyed, set)
		}
	}
}
