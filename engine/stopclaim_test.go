package engine_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// stopInClaim ends the worker's ctx while a claim is in flight, and counts the
// claims that are asked for afterwards.
type stopInClaim struct {
	backend.Backend
	stop  atomic.Pointer[context.CancelFunc]
	after atomic.Int32
}

func (b *stopInClaim) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if ctx.Err() != nil {
		b.after.Add(1)
	}
	cs, changed, err := b.Backend.Claim(ctx, req)
	if stop := b.stop.Load(); len(cs) > 0 && stop != nil {
		(*stop)()
	}
	return cs, changed, err
}

// A worker that was told to stop starts no work: neither a run that a claim in
// flight hands it, nor the one it just gave back.
func TestAStoppingWorkerStartsNoWork(t *testing.T) {
	for range 200 {
		r := newRig(t)
		b := &stopInClaim{Backend: r.be}
		eng := engine.New(b, engine.Log(r.log))
		var began atomic.Int32
		job := workflow.Define("stop-job", func(ctx workflow.Ctx, v in) (out, error) { began.Add(1); return out{}, ctx.Err() })
		h, err := job.Start(r.ctx, eng, in{ID: "o1"})
		if err != nil {
			t.Fatal(err)
		}
		w := eng.Worker()
		if err := w.Register(job); err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(r.ctx)
		b.stop.Store(&stop)
		if err := w.Start(ctx); err == nil {
			t.Error("the stop is not told")
		}
		b.stop.Store(nil)
		if n := began.Load(); n != 0 {
			t.Fatalf("after the stop %d bodies began", n)
		}
		if s := r.status(h.Ref()); s != workflow.StatusQueued {
			t.Fatalf("the run is %s, want it back in the queue", s)
		}
	}
}

// The stop comes while a job runs: the job gives its run back, and the worker
// does not take it again on its way out.
func TestAStoppingWorkerLeavesWhatItGaveBack(t *testing.T) {
	var late int32 // a stop between the worker's look at ctx and its claim is in time for nobody
	for range 200 {
		r := newRig(t)
		b := &stopInClaim{Backend: r.be}
		eng := engine.New(b, engine.Log(r.log))
		ctx, stop := context.WithCancel(r.ctx)
		var began atomic.Int32
		job := workflow.Define("stop-job", func(ctx workflow.Ctx, v in) (out, error) {
			began.Add(1)
			stop()
			<-ctx.Done()
			return out{}, ctx.Err()
		})
		if _, err := job.Start(r.ctx, eng, in{ID: "o1"}); err != nil {
			t.Fatal(err)
		}
		w := eng.Worker()
		if err := w.Register(job); err != nil {
			t.Fatal(err)
		}
		_ = w.Start(ctx)
		if n := began.Load(); n != 1 {
			t.Fatalf("the job began %d times", n)
		}
		late += b.after.Load()
	}
	if late > 50 {
		t.Errorf("a stopped worker claimed once more in %d of 200 rounds", late)
	}
}
