package engine_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var child = workflow.Define("smoke-child", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Run(ctx, "price", func(context.Context) (receipt, error) { return receipt{Total: 42}, nil })
})

var parent = workflow.Define("smoke-parent", func(ctx workflow.Ctx, in order) (receipt, error) {
	if err := workflow.Sleep(ctx, "nap", 10*time.Millisecond); err != nil {
		return receipt{}, err
	}
	return workflow.Call(ctx, "child", child, in)
})

// A flow that calls a child runs from its start to its result, and a drained worker
// stops with no error.
func TestSmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	be := memory.New()
	eng := engine.New(be, engine.Poll(20*time.Millisecond))
	w := eng.Worker()
	if err := w.Register(parent, child); err != nil {
		t.Fatal(err)
	}
	errc := begin(ctx, w)
	h, err := parent.Start(ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := h.Result(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if out.Total != 42 {
		t.Fatalf("total %d", out.Total)
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := stopped(t, errc); err != nil {
		t.Fatal(err)
	}
}

// A start guard that refuses outside starts (lib/guard's shape) leaves no
// row and no notice, and the children a run starts pass it: the engine marks
// them as the library's.
func TestStartGuardRefusesBeforeARunExists(t *testing.T) {
	var ns notices
	guardOutside := func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		if r.Flow != "sg-parent" && !workflow.StartOrigin(ctx).FromLibrary() {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, r)
	}
	r := newRig(t, engine.Observe(ns.observe), engine.InterceptStart(guardOutside))
	kid := workflow.Define("sg-child", func(ctx workflow.Ctx, v in) (out, error) { return out{N: 2}, nil })
	parent := workflow.Define("sg-parent", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "kid", kid, v) })
	r.worker(r.eng, defs(parent, kid))
	if _, err := kid.Start(r.ctx, r.eng, in{ID: "x"}); err != errBlocked {
		t.Fatalf("an outside start of the child: %v, want the refusal", err)
	}
	if p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "sg-child"}); err != nil || len(p.Runs) != 0 {
		t.Fatalf("a refused start left %d runs (%v)", len(p.Runs), err)
	}
	ns.mu.Lock()
	left := len(ns.got)
	ns.mu.Unlock()
	if left != 0 {
		t.Fatalf("a refused start made %d notices", left)
	}
	h, err := parent.Start(r.ctx, r.eng, in{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if o, err := h.Result(r.ctx); err != nil || o.N != 2 {
		t.Fatalf("the parent: %v %v; its child must pass a guard on outside starts", o, err)
	}
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "sg-child"})
	if err != nil || len(p.Runs) != 1 || ns.count(p.Runs[0].ID, journal.RunCreated) != 1 {
		t.Fatalf("the child: %d runs (%v), want one with one created notice", len(p.Runs), err)
	}
}

var shPaid = workflow.NewSignal[string]("paid")

// shFlow waits for nothing, but takes a signal.
var shFlow = workflow.Define("sh", func(workflow.Ctx, in) (out, error) { return out{}, nil }, workflow.Accepts(shPaid))

// endsFirst is a store in which the run a signal goes to ends just before the
// signal comes.
type endsFirst struct {
	*Backend
	came  []workflow.RunID     // where a signal went
	after func(journal.Record) // then, before the signal's own write
}

func (b *endsFirst) Deliver(ctx context.Context, id workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	b.came = append(b.came, id)
	if _, err := b.Cancel(ctx, id); err != nil {
		return nil, err
	}
	if b.after != nil {
		b.after(sig)
	}
	return b.Backend.Deliver(ctx, id, sig)
}

// A start with a signal finds the key's run, which ends before the signal
// reaches it. The key is free then, so a new run is started with the signal; with
// a kept key it is ErrRunEnded; and a key that is taken again and again ends the
// rounds. The signal is kept at most once.
func TestStartWithSignalWhoseRunEndsBetween(t *testing.T) {
	setup := func(t *testing.T, opts ...workflow.StartOption) (*rig, *endsFirst, workflow.RunID, func() (workflow.RunRef, error)) {
		r := newFakeRig(t)
		be := &endsFirst{Backend: r.be}
		r.eng = engine.New(be, logTo(r.log), engine.Clock(r.fk))
		opts = append(opts, workflow.Key("k"))
		first, err := shFlow.Start(r.ctx, r.eng, in{ID: "x"}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		return r, be, first.Ref().ID, func() (workflow.RunRef, error) {
			h, err := shFlow.Start(r.ctx, r.eng, in{ID: "x"}, append(opts, workflow.WithSignal(shPaid, "yes", workflow.DeliveryID("evt-1")))...)
			return h.Ref(), err
		}
	}
	kept := func(r *rig, id workflow.RunID) (n int) {
		s, err := r.be.Snapshot(r.ctx, id)
		if err != nil {
			r.t.Fatal(err)
		}
		for _, rec := range s.Records {
			if rec.DeliveryID == "evt-1" {
				n++
			}
		}
		return n
	}
	t.Run("the key is free", func(t *testing.T) {
		r, be, first, again := setup(t)
		ref, err := again()
		if err != nil || ref.ID == first || len(be.came) != 1 {
			t.Fatalf("run %s, %v after %d deliveries; want a new run after one", ref.ID, err, len(be.came))
		}
		if kept(r, first) != 0 || kept(r, ref.ID) != 1 {
			t.Fatalf("the first run keeps %d of the signal, the new one %d; want 0 and 1", kept(r, first), kept(r, ref.ID))
		}
		if later, err := again(); !errors.Is(err, workflow.ErrExists) || later != ref || kept(r, ref.ID) != 1 { // that run ended too, and has the delivery
			t.Fatalf("the same start later: %v %v, want ErrExists of %v with one signal", later, err, ref)
		}
	})
	t.Run("the key is kept", func(t *testing.T) {
		r, be, first, again := setup(t, workflow.KeepKey())
		if ref, err := again(); !errors.Is(err, workflow.ErrRunEnded) || ref.ID != first {
			t.Fatalf("%v, %v; want ErrRunEnded of run %s", ref, err, first)
		}
		if n := kept(r, first); n != 0 {
			t.Fatalf("the ended run keeps %d of the signal", n)
		}
		if len(be.came) != 2 { // the same run again says that the key is kept
			t.Errorf("%d rounds, want 2", len(be.came))
		}
	})
	t.Run("the ended run is pruned too", func(t *testing.T) {
		for name, opts := range map[string][]workflow.StartOption{"free": nil, "kept": {workflow.KeepKey()}} {
			r, be, first, again := setup(t, opts...)
			be.after = func(journal.Record) {
				be.after = nil
				r.fk.Advance(time.Minute)
				if n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.fk.Now(), N: 10}); n != 1 || err != nil {
					t.Fatalf("pruned %d runs, %v", n, err)
				}
			}
			ref, err := again()
			if opts != nil {
				if !errors.Is(err, workflow.ErrRunEnded) || ref.ID != first {
					t.Errorf("%s: %v, %v; want ErrRunEnded of run %s", name, ref, err, first)
				}
			} else if err != nil || ref.ID == first || kept(r, ref.ID) != 1 {
				t.Errorf("%s: %v, %v; want a new run with the signal", name, ref, err)
			}
		}
	})
	t.Run("another start is always faster", func(t *testing.T) {
		r, be, _, again := setup(t)
		be.after = func(journal.Record) {
			if _, err := shFlow.Start(r.ctx, engine.New(r.be, engine.Clock(r.fk)), in{ID: "x"}, workflow.Key("k")); err != nil {
				t.Error(err)
			}
		}
		if _, err := again(); !errors.Is(err, workflow.ErrRunEnded) || len(be.came) != 4 {
			t.Fatalf("%v after %d rounds, want ErrRunEnded after the first and three more", err, len(be.came))
		}
		for _, id := range be.came {
			if kept(r, id) != 0 {
				t.Errorf("run %s keeps the signal of a start that failed", id)
			}
		}
	})
}

// A start refused for its input names the run that holds the key, in the app's
// transaction too, and no run when the key is free by then.
func TestKeyConflictNamesTheRun(t *testing.T) {
	r := newFakeRig(t)
	be := &txMemory{Backend: r.be}
	eng := engine.New(be, logTo(r.log), engine.Clock(r.fk))
	first, err := shFlow.Start(r.ctx, eng, in{ID: "x"}, workflow.Key("k"))
	if err != nil {
		t.Fatal(err)
	}
	for name, host := range map[string]workflow.Host{"Start": eng, "StartTx": eng.Tx(nopTxFor(t))} {
		h, err := shFlow.Start(r.ctx, host, in{ID: "other"}, workflow.Key("k"))
		if !errors.Is(err, workflow.ErrKeyConflict) || h.Ref() != first.Ref() {
			t.Errorf("%s: %v, %v; want ErrKeyConflict and %v", name, h.Ref(), err, first.Ref())
		}
	}
	// another store, on which the run that holds the key ends right after the refusal
	ending := &hooked{Backend: r.be, create: func(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
		cs, err := r.be.Create(ctx, runs...)
		if errors.Is(err, workflow.ErrKeyConflict) {
			if row, err := r.be.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key}); err == nil {
				_, _ = r.be.Cancel(ctx, row.ID)
			}
		}
		return cs, err
	}}
	gone := engine.New(ending, logTo(r.log), engine.Clock(r.fk))
	h, err := shFlow.Start(r.ctx, gone, in{ID: "other"}, workflow.Key("k"))
	if !errors.Is(err, workflow.ErrKeyConflict) || h.Ref().ID != "" {
		t.Errorf("the run ended just after: %v, %v; want ErrKeyConflict and no run", h.Ref(), err)
	}
}

var (
	errDeploy = errors.New("a deploy stops this process")
	errDriver = errors.New("write tcp: i/o timeout")
)

// A worker stopped while it still starts says what stopped it, as one stopped
// later does: a host that stops early reads no failure.
func TestAStopDuringTheStartNamesItsCause(t *testing.T) {
	ctx, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	w := engine.New(&hooked{Backend: newBackend(), now: func(ctx context.Context) (time.Time, error) {
		stop(errDeploy) // the first read of the clock is cut off by it, and answers as a driver may: with a timeout of its own
		<-ctx.Done()
		return time.Time{}, errDriver
	}}).Worker()
	if err := w.Register(workflow.Define("stopped", func(workflow.Ctx, in) (int, error) { return 1, nil })); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(ctx); !errors.Is(err, errDeploy) || !errors.Is(err, errDriver) {
		t.Errorf("Start: %v, want the stop's cause and the store's error", err)
	}
}

// A call starts a run with a signal, and is made again when that run has ended. It finds the
// run, which got the signal when it was made, and goes on; also when the history of the run
// is pruned. Another signal is refused, since an ended run takes none.
func TestAStartWithASignalMadeAgainAfterTheRunEnded(t *testing.T) {
	for name, c := range map[string]struct {
		second string
		prune  bool
		want   error
	}{
		"ended":                    {second: "yes"},
		"ended and pruned":         {second: "yes", prune: true},
		"ended, with another send": {second: "no", want: workflow.ErrRunEnded},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t)
			var refs []workflow.RunRef
			caller := workflow.Define("caller", func(ctx workflow.Ctx, _ in) (out, error) {
				return workflow.Run(ctx, "start", func(ctx context.Context) (out, error) {
					value := "yes"
					if len(refs) > 0 {
						value = c.second
					}
					h, err := shFlow.Start(ctx, r.eng, in{ID: "x"}, workflow.WithSignal(shPaid, value))
					refs = append(refs, h.Ref())
					if err != nil || len(refs) > 1 {
						return out{}, err
					}
					if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
						return out{}, err
					}
					if c.prune {
						r.fk.Advance(time.Minute)
						if n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.fk.Now(), N: 10}); n != 1 || err != nil {
							t.Errorf("setting: pruned %d runs, %v", n, err)
						}
					}
					return out{}, errors.New("the connection broke after the start")
				}, workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
			})
			_, err := workflow.RunInline(r.ctx, caller, in{})
			if len(refs) != 2 || refs[0] != refs[1] {
				t.Fatalf("the two tries found the runs %v, want one", refs)
			}
			if !errors.Is(err, c.want) {
				t.Errorf("the call made again: %v, want %v", err, c.want)
			}
		})
	}
}
