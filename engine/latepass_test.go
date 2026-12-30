package engine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// A Renew that does not return when its ctx ends (a driver blocked in a socket
// read or a COMMIT) must not keep the pass alive past the lease.
func TestLeaseFenceWhileRenewIgnoresItsCtx(t *testing.T) {
	const lease = 1500 * time.Millisecond
	stuck := make(chan struct{})
	r := newRig(t)
	be := &renewer{Backend: r.be, fn: func(context.Context) error { <-stuck; return context.DeadlineExceeded }}
	be.first.Store(true)
	var running, most, entered atomic.Int32
	fl := workflow.Define("deaf", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "pay", func(c context.Context) (out, error) {
			entered.Add(1)
			n := running.Add(1)
			defer running.Add(-1)
			if n > most.Load() {
				most.Store(n)
			}
			select { // an action that honours its ctx
			case <-c.Done():
				return out{}, c.Err()
			case <-time.After(3 * lease):
				return out{N: 1}, nil
			}
		})
	})
	e1 := engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Lease(lease))
	r.worker(e1, defs(fl), engine.Slots(1))
	h, err := fl.Start(r.ctx, e1, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("first pass", func() bool { return running.Load() == 1 })
	r.worker(engine.New(r.be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Lease(lease)), defs(fl))
	r.eventually("another worker's pass", func() bool { return entered.Load() == 2 })
	n := most.Load()
	close(stuck)
	_, _ = h.Result(r.ctx)
	if n > 1 {
		t.Fatalf("%d passes ran the action at once: the first was not fenced at its lease's end while its Renew hung", n)
	}
}

// zombie freezes one process inside the Get of a Call's timeout.
type zombie struct {
	*memory.Backend
	frozen chan struct{}
	thaw   chan struct{}
	did    chan error
	hit    atomic.Bool
}

func (z *zombie) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	if ref.Flow == "latechild" && ref.Key != "" && !z.hit.Swap(true) {
		close(z.frozen)
		<-z.thaw
		ctx = context.WithoutCancel(ctx)
	}
	return z.Backend.Get(ctx, ref)
}

func (z *zombie) Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	cs, err := z.Backend.Cancel(context.WithoutCancel(ctx), id)
	select {
	case z.did <- err:
	default:
	}
	return cs, err
}

func (z *zombie) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if z.hit.Load() { // the whole process is frozen
		<-ctx.Done()
		return false, ctx.Err()
	}
	return z.Backend.Renew(ctx, run, l, d)
}

// Claim: a frozen process takes no run either.
func (z *zombie) Claim(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if z.hit.Load() {
		return nil, nil, nil
	}
	return z.Backend.Claim(ctx, r)
}

// A pass that froze as its Call timed out, and goes on after another worker
// ended the run and an operator reset it, does not stop the child of the new
// attempt (design 6.5).
func TestALatePassLeavesTheNextAttemptsChild(t *testing.T) {
	const lease = 600 * time.Millisecond
	r := newRig(t)
	z := &zombie{Backend: r.be, frozen: make(chan struct{}), thaw: make(chan struct{}), did: make(chan error, 1)}
	sig := workflow.NewSignal[string]("go")
	child := workflow.Define("latechild", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Wait(ctx, "w", sig); err != nil {
			return out{}, err
		}
		return out{N: 7}, nil
	}, workflow.Accepts(sig))
	parent := workflow.Define("lateparent", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Call(ctx, "c", child, v, workflow.Timeout(400*time.Millisecond))
	})
	opts := []engine.Option{engine.Poll(10 * time.Millisecond), engine.Log(r.log), engine.Lease(lease)}
	e1 := engine.New(z, opts...)
	r.worker(e1, defs(parent))
	e2 := engine.New(r.be, opts...)
	r.worker(e2, defs(child))
	h, err := parent.Start(r.ctx, e2, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, z.frozen, "the timeout's cancel")
	e3 := engine.New(r.be, opts...)
	r.worker(e3, defs(parent)) // another process takes the run
	r.eventually("parent failed by its timeout", func() bool {
		row, err := r.be.Get(r.ctx, h.Ref())
		return err == nil && row.Status == journal.RunFailed
	})
	// an operator resets the run: the call starts its child again under the same key
	if err := e3.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); err != nil {
		t.Fatal(err)
	}
	var kid backend.RunRow
	r.eventually("the child's second attempt waits", func() bool {
		p, _ := r.be.Query(r.ctx, backend.RunQuery{Flow: "latechild"})
		if len(p.Runs) == 1 && p.Runs[0].Attempt == 2 && p.Runs[0].Status == journal.RunWaiting {
			kid = p.Runs[0]
			return true
		}
		return false
	})
	close(z.thaw)
	select {
	case err := <-z.did:
		t.Errorf("the late pass sent a cancel to the next attempt's child: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	if row, err := r.be.Get(r.ctx, workflow.RunRef{ID: kid.ID}); err != nil || row.Status != journal.RunWaiting {
		t.Errorf("the next attempt's child is %s (%v), want it waiting", row.Status, err)
	}
}
