package engine_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// statuses are the statuses a run's notices named, in order.
func (n *notices) statuses(run workflow.RunID) []workflow.RunStatus {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []workflow.RunStatus
	for _, o := range n.got {
		if o.Run == run && o.Status != "" {
			out = append(out, o.Status)
		}
	}
	return out
}

// want waits until as many statuses were told of a run as these, and checks
// that each was told once, in this order. A status that hands the run to the
// next pass is told by whoever wrote it, who may be slower than that pass, so
// those may come at any place.
func (n *notices) want(r *rig, run workflow.RunID, want ...workflow.RunStatus) {
	r.t.Helper()
	r.eventually("the last notice", func() bool { return len(n.statuses(run)) >= len(want) })
	r.idle(r.eng)
	split := func(all []workflow.RunStatus) (own, handed []workflow.RunStatus) {
		for _, s := range all {
			if s == journal.RunCreated || s == journal.RunQueued || s == journal.RunContinued {
				handed = append(handed, s)
			} else {
				own = append(own, s)
			}
		}
		slices.Sort(handed)
		return own, handed
	}
	got := n.statuses(run)
	own, handed := split(got)
	wantOwn, wantHanded := split(want)
	if !slices.Equal(own, wantOwn) || !slices.Equal(handed, wantHanded) {
		r.t.Errorf("notices of run %s: %v, want %v", run, got, want)
	}
}

// A run asked to cancel whose pass ends another way is told cancelled, the
// status the store wrote, never the one the pass asked for.
func TestCancelledHoweverThePassEnds(t *testing.T) {
	for _, mode := range []string{"parks", "fails", "stopped"} {
		t.Run(mode, func(t *testing.T) {
			var ns notices
			r := newRig(t, engine.Observe(ns.observe))
			entered, goOn := make(chan struct{}), make(chan struct{})
			sig := workflow.NewSignal[string]("go")
			fl := workflow.Define("ch-c", func(ctx workflow.Ctx, v in) (out, error) {
				_, err := workflow.Run(ctx, "hold", func(ctx context.Context) (out, error) {
					close(entered)
					select {
					case <-goOn:
					case <-ctx.Done():
						return out{}, ctx.Err()
					}
					if mode == "fails" {
						return out{}, errors.New("boom")
					}
					return out{}, nil
				})
				if err != nil {
					return out{}, err
				}
				_, err = workflow.Wait(ctx, "w", sig)
				return out{}, err
			}, workflow.Accepts(sig))
			w := r.worker(r.eng, defs(fl))
			h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
			if err != nil {
				t.Fatal(err)
			}
			recv(t, entered, "the step")
			if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
				t.Fatal(err)
			}
			if mode == "stopped" {
				c, cancel := context.WithCancel(r.ctx)
				cancel()
				_ = w.Drain(c)
			} else {
				close(goOn)
			}
			ns.want(r, h.Ref().ID, journal.RunCreated, journal.RunRunning, journal.RunCancelled)
			if end := ns.first(h.Ref().ID, journal.RunCancelled); end.Left != journal.PassSettled || end.Pass == "" {
				t.Errorf("the cancelled notice is not the pass's own end: %+v", end)
			}
		})
	}
}

// The same for a pass that asks for another try: a plain job's, which goes
// back to queued, and a call's, which parks the run until its backoff ends.
func TestCancelledThoughThePassWantsARetry(t *testing.T) {
	entered, goOn := map[string]chan struct{}{}, map[string]chan struct{}{}
	for _, mode := range []string{"job", "call"} {
		entered[mode], goOn[mode] = make(chan struct{}, 9), make(chan struct{})
	}
	work := func(ctx context.Context, mode string) (out, error) {
		entered[mode] <- struct{}{}
		hold(t, goOn[mode])
		return out{}, errors.New("upstream down")
	}
	policy := workflow.RetryPolicy{Attempts: 5, Initial: time.Hour}
	flows := map[string]workflow.Flow[in, out]{
		"job": workflow.Define("ch-job", func(ctx workflow.Ctx, v in) (out, error) { return work(ctx, "job") }, workflow.Retry(policy)),
		"call": workflow.Define("ch-call", func(ctx workflow.Ctx, v in) (out, error) {
			return workflow.Run(ctx, "try", func(ctx context.Context) (out, error) { return work(ctx, "call") }, workflow.Retry(policy))
		}),
	}
	for mode, fl := range flows {
		t.Run(mode, func(t *testing.T) {
			var ns notices
			r := newRig(t, engine.Observe(ns.observe))
			r.worker(r.eng, defs(fl))
			h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
			if err != nil {
				t.Fatal(err)
			}
			recv(t, entered[mode], "the step")
			if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
				t.Fatal(err)
			}
			close(goOn[mode])
			ns.want(r, h.Ref().ID, journal.RunCreated, journal.RunRunning, journal.RunCancelled)
		})
	}
}

// A continue is told as continued, naming the next generation, before the end
// of its pass.
func TestContinueIsTold(t *testing.T) {
	var ns notices
	r := newRig(t, engine.Observe(ns.observe))
	var fl workflow.Flow[int, int]
	fl = workflow.Define("ch-cont", func(ctx workflow.Ctx, v int) (int, error) {
		if v == 0 {
			return 0, fl.ContinueAsNew(ctx, 1)
		}
		return v, nil
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	id := h.Ref().ID
	ns.want(r, id, journal.RunCreated, journal.RunRunning, journal.RunContinued, journal.RunQueued, journal.RunRunning, journal.RunDone)
	c, q, done := ns.first(id, journal.RunContinued), ns.first(id, journal.RunQueued), ns.first(id, journal.RunDone)
	if c.Generation != 1 || c.Next == "" || c.Next != done.Instance || c.Instance == c.Next || c.Pass == "" {
		t.Errorf("the continued notice: %+v; the next generation is %s", c, done.Instance)
	}
	if q.Generation != 2 || q.Instance != c.Next || q.Pass != c.Pass || q.Left != journal.PassSettled {
		t.Errorf("the end of the pass that continued: %+v", q)
	}
}

// cutOff is a backend its worker cannot renew or settle through, as after a
// network cut.
type cutOff struct {
	*memory.Backend
	cut atomic.Bool
}

func (b *cutOff) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if b.cut.Load() {
		return false, errors.New("cut off")
	}
	return b.Backend.Renew(ctx, run, l, d)
}

func (b *cutOff) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if b.cut.Load() {
		return nil, errors.New("cut off")
	}
	return b.Backend.Settle(ctx, l, s)
}

// A cancel asked of a run whose worker is cut off is carried out by the next
// claim, which hands the run to no pass; the engine that claimed tells it.
func TestCancelCarriedOutByAClaimIsTold(t *testing.T) {
	var ns notices
	r := newRig(t)
	be := &cutOff{Backend: r.be}
	be.cut.Store(true)
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), engine.Lease(300*time.Millisecond), engine.Observe(ns.observe), engine.Grace(10*time.Millisecond), engine.Log(r.log))
	entered := make(chan struct{}, 9)
	fl := workflow.Define("ch-ll", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "w", func(ctx context.Context) (out, error) {
			entered <- struct{}{}
			<-ctx.Done()
			return out{}, ctx.Err()
		})
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the step")
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	ns.want(r, h.Ref().ID, journal.RunCreated, journal.RunRunning, journal.RunCancelled)
}

// A write tells of every run it changed: the children a cancel ends, however
// it reaches them, and the parent a child's end wakes.
func TestOneWriteTellsEveryRun(t *testing.T) {
	sig := workflow.NewSignal[string]("go")
	kid := workflow.Define("ch-kid", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "w", sig)
		return out{}, err
	}, workflow.Accepts(sig))
	par := workflow.Define("ch-par", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "k", kid, v) })
	acts := map[string]struct {
		do          func(r *rig, h workflow.Handle[out], child workflow.RunRef) error
		parent, kid []workflow.RunStatus // after both wait
	}{
		"cancel": {func(r *rig, h workflow.Handle[out], _ workflow.RunRef) error { return r.eng.Cancel(r.ctx, h.Ref()) },
			[]workflow.RunStatus{journal.RunCancelled}, []workflow.RunStatus{journal.RunCancelled}},
		"cancel matching": {func(r *rig, _ workflow.Handle[out], _ workflow.RunRef) error {
			_, err := r.eng.CancelMatching(r.ctx, backend.RunQuery{Flow: "ch-par"})
			return err
		}, []workflow.RunStatus{journal.RunCancelled}, []workflow.RunStatus{journal.RunCancelled}},
		"signal": {func(r *rig, _ workflow.Handle[out], child workflow.RunRef) error {
			return workflow.Send(r.ctx, r.eng, child, sig, "yes")
		}, []workflow.RunStatus{journal.RunQueued, journal.RunRunning, journal.RunDone}, []workflow.RunStatus{journal.RunQueued, journal.RunRunning, journal.RunDone}},
		"cancel of the child": {func(r *rig, _ workflow.Handle[out], child workflow.RunRef) error { return r.eng.Cancel(r.ctx, child) },
			[]workflow.RunStatus{journal.RunQueued, journal.RunRunning, journal.RunFailed}, []workflow.RunStatus{journal.RunCancelled}},
	}
	for name, act := range acts {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var ns notices
			r := newRig(t, engine.Observe(func(o journal.Observed) {
				if o.Status == journal.RunQueued {
					// whoever woke the run tells it late: after the pass it woke
					within(waitMax, func() bool { return ns.count(o.Run, journal.RunRunning) >= 2 })
				}
				ns.observe(o)
			}))
			r.worker(r.eng, defs(kid, par))
			h, err := par.Start(r.ctx, r.eng, in{ID: "a"})
			if err != nil {
				t.Fatal(err)
			}
			r.eventually("both wait", func() bool {
				rs := r.runsOf("ch-kid")
				return len(rs) == 1 && rs[0].Status == journal.RunWaiting && r.status(h.Ref()) == journal.RunWaiting
			})
			child := workflow.RunRef{Flow: "ch-kid", ID: r.runsOf("ch-kid")[0].ID}
			r.idle(r.eng)
			before := []workflow.RunStatus{journal.RunCreated, journal.RunRunning, journal.RunWaiting}
			if err := act.do(r, h, child); err != nil {
				t.Fatal(err)
			}
			ns.want(r, h.Ref().ID, append(slices.Clone(before), act.parent...)...)
			ns.want(r, child.ID, append(slices.Clone(before), act.kid...)...)
		})
	}
}

// A pause names a queue or a flow: one that names both would match nothing,
// and is refused.
func TestPauseNamingBothRefused(t *testing.T) {
	r := newRig(t)
	if err := r.eng.Pause(r.ctx, backend.PauseTarget{Queue: "q", Flow: "f"}); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("pause of a queue and a flow: %v, want ErrMisuse", err)
	}
	if got, _ := r.eng.Paused(r.ctx); len(got) != 0 {
		t.Fatalf("a refused pause left %v paused", got)
	}
}

// A run stopped as changed by its child names the child on its row, so an
// operator page never reads the id out of the error text.
func TestChangedByOnTheRow(t *testing.T) {
	r := newRig(t)
	type was struct{ Born string }
	type now struct{ Born time.Time }
	asked := workflow.Define("cb-child", func(ctx workflow.Ctx, v was) (out, error) { return out{}, nil })
	runs := workflow.Define("cb-child", func(ctx workflow.Ctx, v now) (out, error) { return out{}, nil })
	parent := workflow.Define("cb-parent", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Call(ctx, "kid", asked, was{Born: "soon"})
	})
	r.worker(r.eng, defs(parent, runs))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent stopped as changed", func() bool { return r.status(h.Ref()) == journal.RunChanged })
	kids, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "cb-child"})
	if err != nil || len(kids.Runs) != 1 {
		t.Fatalf("children: %d (%v)", len(kids.Runs), err)
	}
	row, err := r.eng.Get(r.ctx, h.Ref())
	if err != nil || row.ChangedBy != kids.Runs[0].ID {
		t.Fatalf("the parent's ChangedBy is %q (%v), want %s", row.ChangedBy, err, kids.Runs[0].ID)
	}
}
