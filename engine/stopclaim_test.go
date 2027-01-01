package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// stoppedInCommit is a store on a network: a claim is saved, and while its answer is on the
// way the host stops the worker. A driver gives up when its ctx ends.
type stoppedInCommit struct {
	*memory.Backend
	stop   context.CancelFunc
	answer <-chan time.Time // nil: it never comes
	saved  int              // the runs of that claim; read once Start has returned
}

func (b *stoppedInCommit) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	cs, changed, err := b.Backend.Claim(ctx, req)
	if err != nil || len(cs) == 0 || b.saved > 0 {
		return cs, changed, err
	}
	b.saved = len(cs)
	b.stop()
	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-b.answer:
		return cs, changed, nil
	}
}

// stopWhileClaiming runs a worker that is stopped while its claim is on the way, and answers the
// run once Start has returned.
func stopWhileClaiming(t *testing.T, answer <-chan time.Time) backend.RunRow {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	be := &stoppedInCommit{Backend: memory.New(), stop: stop, answer: answer}
	eng := engine.New(be, engine.Logger(nil))
	ran := false
	job := workflow.Define("stop-in-claim", func(workflow.Ctx, int) (int, error) { ran = true; return 0, nil })
	h, err := job.Start(t.Context(), eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	w := eng.Worker()
	if err := w.Register(job); err != nil {
		t.Fatal(err)
	}
	_ = w.Start(ctx)
	if be.saved != 1 || ran {
		t.Fatalf("setting: the stopped claim had %d runs, want 1; the body ran: %v, want false", be.saved, ran)
	}
	row, err := eng.Get(t.Context(), h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	return row
}

// TestAStopDuringAClaimLeavesNoRunLeased: a run whose claim was saved as the worker was
// stopped is given back. It does not wait until its lease ends, as one of a worker that died.
func TestAStopDuringAClaimLeavesNoRunLeased(t *testing.T) {
	t.Parallel()
	if row := stopWhileClaiming(t, time.After(300*time.Millisecond)); row.Status != journal.RunQueued {
		t.Errorf("after a clean stop the run is %s until %v, want queued: no worker has it", row.Status, row.LeaseEnd)
	}
}

// TestAClaimThatHangsDoesNotHoldStart: Start gives up on a claim that never answers, long
// before the lease it asked for would end.
func TestAClaimThatHangsDoesNotHoldStart(t *testing.T) {
	t.Parallel()
	began := time.Now()
	stopWhileClaiming(t, nil)
	if took := time.Since(began); took > 20*time.Second {
		t.Errorf("Start waited %v for a claim that never answers, want about five seconds", took)
	}
}
