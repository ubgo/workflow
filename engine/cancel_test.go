package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// One cancelled run sends one cancelled notice, from whichever write ended
// it: the pass's when a worker claimed the run between the Cancel's read and
// its write, even when that pass ended the run before the Cancel returned,
// and the Cancel's own when no pass held the run.
func TestCancelNoticesOnce(t *testing.T) {
	t.Run("claimed between the read and the write", func(t *testing.T) { cancelNotices(t, true, true) })
	t.Run("running before the read", func(t *testing.T) { cancelNotices(t, true, false) })
	t.Run("queued", func(t *testing.T) { cancelNotices(t, false, false) })
}

func cancelNotices(t *testing.T, byPass, claimInside bool) {
	var ns notices
	r := newRig(t)
	var asked atomic.Bool // the Cancel under test has begun
	between := func() {}  // runs after that Cancel's read of the run and before its write
	be := &hooked{Backend: r.be, get: func(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
		row, err := r.be.Get(ctx, ref)
		if asked.CompareAndSwap(true, false) {
			between()
		}
		return row, err
	}}
	if byPass { // the write returns only once the pass ended the run
		be.cancel = func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			cs, err := r.be.Cancel(ctx, id)
			if err == nil {
				within(ctx, waitMax, func() bool {
					row, gerr := r.be.Get(ctx, workflow.RunRef{ID: id})
					return gerr != nil || row.Status == journal.RunCancelled
				})
			}
			return cs, err
		}
	}
	r.eng = r.engineOn(be, engine.Lease(time.Second), engine.Observe(ns.observe))
	entered := make(chan struct{})
	fl := workflow.Define("cr-hold", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "hold", func(ctx context.Context) (out, error) {
			close(entered)
			<-ctx.Done()
			return out{}, ctx.Err()
		})
	})
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	id := h.Ref().ID
	claim := func() {
		r.worker(r.eng, defs(fl))
		recv(t, entered, "the step")
	}
	switch {
	case claimInside:
		between = claim
	case byPass:
		claim()
	}
	asked.Store(true)
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.eventually("the cancelled notice", func() bool { return ns.count(id, journal.RunCancelled) >= 1 })
	if byPass {
		r.idle(r.eng)
	}
	if n := ns.count(id, journal.RunCancelled); n != 1 {
		t.Fatalf("%d cancelled notices, want one", n)
	}
	if got := ns.first(id, journal.RunCancelled).Pass != ""; got != byPass {
		t.Fatalf("the notice came from the pass: %v, want %v", got, byPass)
	}
}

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
		eng := engine.New(b, logTo(r.log))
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
		eng := engine.New(b, logTo(r.log))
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

// A CancelMatching with a Limit below 0 is refused and cancels nothing; one of
// 0 cancels all that match.
func TestCancelMatchingLimit(t *testing.T) {
	r := newRig(t)
	r.eng = r.engine()
	fl := workflow.Define("cr-limit", func(workflow.Ctx, in) (out, error) { return out{}, nil })
	refs := []workflow.RunRef{}
	for _, id := range []string{"a", "b"} {
		h, err := fl.Start(r.ctx, r.eng, in{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, h.Ref())
	}
	n, err := r.eng.CancelMatching(r.ctx, backend.RunQuery{Flow: "cr-limit", Limit: -1})
	if n != 0 || !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("a limit of -1 cancelled %d runs, %v; want ErrMisuse", n, err)
	}
	for _, ref := range refs {
		if st := r.status(ref); st != journal.RunQueued {
			t.Fatalf("after the refusal a run is %s, want queued", st)
		}
	}
	if n, err := r.eng.CancelMatching(r.ctx, backend.RunQuery{Flow: "cr-limit"}); n != 2 || err != nil {
		t.Fatalf("a limit of 0 cancelled %d runs, %v; want both", n, err)
	}
}

// CancelMatching works in parts of 500, and a Limit counts over all of them.
func TestCancelMatchingInParts(t *testing.T) {
	r := newRig(t)
	const runs, limit = 1150, 700
	fl := tickFlow("cr-parts") // no worker serves it
	for range runs {
		if _, err := fl.Start(r.ctx, r.eng, in{ID: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	for what, want := range []int{limit, runs - limit, 0} {
		q := backend.RunQuery{Flow: "cr-parts"}
		if what == 0 {
			q.Limit = limit
		}
		if n, err := r.eng.CancelMatching(r.ctx, q); n != want || err != nil {
			t.Errorf("with a Limit of %d it cancelled %d runs, %v; want %d", q.Limit, n, err, want)
		}
	}
}
