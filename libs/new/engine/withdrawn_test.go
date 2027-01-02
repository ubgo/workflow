package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// oldLook is a store that lets then happen between the first look of a pass that sees an
// end of a child and the answer to that look.
type oldLook struct {
	*Backend
	began atomic.Bool
	then  func()
}

func (b *oldLook) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	s, err := b.Backend.Snapshot(ctx, run)
	for _, r := range s.Records {
		if r.Kind == journal.KindSignal && strings.HasPrefix(r.ID, "~end") && b.began.CompareAndSwap(false, true) {
			b.then()
		}
	}
	return s, err
}

// A pass read the end of a child that is reset alone right after, and then the signals
// that came since. It takes the end of the child's second attempt, and not the one that
// was withdrawn: the store would refuse that, and the parent be given back for 30 seconds.
func TestAWithdrawnEndIsForgottenByThePassThatReadIt(t *testing.T) {
	r := newRig(t)
	begin, never := workflow.NewSignal[int]("begin"), workflow.NewSignal[int]("never")
	var tried atomic.Bool
	kid := workflow.Define("twice-kid", func(ctx workflow.Ctx, v in) (out, error) {
		if v.ID == "waits" {
			return out{}, second(workflow.Wait(ctx, "never", never))
		}
		if tried.CompareAndSwap(false, true) {
			return out{}, errors.New("the first attempt fails")
		}
		return out{N: 7}, nil
	}, workflow.Accepts(never))
	fl := workflow.Define("hears-once", func(ctx workflow.Ctx, _ in) (string, error) {
		g, err := workflow.Spawn(ctx, "kids", kid, []in{{ID: "fails"}, {ID: "waits"}}, workflow.ReportEach())
		if err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "begin", begin); err != nil {
			return "", err
		}
		c, err := workflow.Wait(ctx, "one", g.Ended())
		return string(c.Status), err
	}, workflow.Accepts(begin))
	be := &oldLook{Backend: r.be}
	be.then = func() {
		kid := r.failedOf("twice-kid")
		if err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: journal.FromBody}); err != nil {
			t.Errorf("the reset of the child alone: %v", err)
		}
		r.eventually("the child to be done", func() bool { return r.status(kid) == journal.RunDone })
		if err := workflow.Send(r.ctx, r.eng, r.only("hears-once"), begin, 1); err != nil {
			t.Error(err)
		}
	}
	r.worker(r.engineOn(be), defs(fl, kid))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent to be done", func() bool { return r.status(h.Ref()) == journal.RunDone })
	if got, err := h.Result(r.ctx); err != nil || got != "done" || !be.began.Load() {
		t.Errorf("the parent heard %q, %v; want the end of the second attempt", got, err)
	}
	if strings.Contains(r.log.String(), "gave the run back") {
		t.Errorf("a pass gave the run back:\n%s", r.log.String())
	}
}

// A pass takes the end of a child that was reset alone since the pass read it, with no
// look at the signals in between. The store refuses that, and the run is due again at
// once, by a clock that stands still: nothing is wrong that time would mend.
func TestARefusedTakeOfAWithdrawnEndIsTriedAgainAtOnce(t *testing.T) {
	r := newFakeRig(t)
	var tried atomic.Bool
	kid := workflow.Define("once-failed", func(workflow.Ctx, in) (out, error) {
		if tried.CompareAndSwap(false, true) {
			return out{}, errors.New("the first attempt fails")
		}
		return out{N: 7}, nil
	})
	fl := workflow.Define("calls-once", func(ctx workflow.Ctx, _ in) (out, error) {
		return workflow.Call(ctx, "kid", kid, in{ID: "c"})
	})
	be := &oldLook{Backend: r.be}
	eng := r.engineOn(be)
	be.then = func() {
		kid := r.failedOf("once-failed")
		if err := eng.Reset(r.ctx, kid, journal.ResetRequest{From: journal.FromBody}); err != nil {
			t.Errorf("the reset of the child alone: %v", err)
		}
		r.eventually("the child to be done", func() bool { return r.status(kid) == journal.RunDone })
	}
	r.worker(eng, defs(fl, kid))
	h, err := fl.Start(r.ctx, eng, in{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent to be done", func() bool { return r.status(h.Ref()) == journal.RunDone })
	if got, err := h.Result(r.ctx); err != nil || got.N != 7 {
		t.Errorf("the parent has %+v, %v; want the result of the second attempt", got, err)
	}
	if !strings.Contains(r.log.String(), journal.ErrWithdrawn.Error()) {
		t.Errorf("setting: no take was refused as withdrawn:\n%s", r.log.String())
	}
}

// A job whose own work met a withdrawn end, as with a RunInline inside it, failed a try
// like any other: the next one waits as the job's policy says.
func TestAWithdrawnEndInTheErrorOfAJobKeepsItsBackoff(t *testing.T) {
	r := newFakeRig(t)
	policy := workflow.RetryPolicy{Attempts: 2, Initial: time.Hour}
	job := workflow.Define("meets-one", func(workflow.Ctx, in) (out, error) {
		return out{}, fmt.Errorf("the inner run: %w", journal.ErrWithdrawn)
	}, workflow.JobRetry(policy))
	r.worker(r.eng, defs(job))
	h, err := job.Start(r.ctx, r.eng, in{ID: "j"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	row, err := r.eng.Get(r.ctx, h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if d := row.DueAt.Sub(r.fk.Now()); row.Status != journal.RunQueued || d != time.Hour {
		t.Errorf("after its first try the job is %s and due in %v, want queued and due in an hour", row.Status, d)
	}
}
