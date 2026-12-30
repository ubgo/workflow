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

var shPaid = workflow.NewSignal[string]("paid")

// shFlow waits for nothing, but takes a signal.
var shFlow = workflow.Define("sh", func(workflow.Ctx, in) (out, error) { return out{}, nil }, workflow.Accepts(shPaid))

// endsFirst is a store in which the run a signal goes to ends just before the
// signal comes.
type endsFirst struct {
	*memory.Backend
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
		r.eng = engine.New(be, engine.Log(r.log), engine.Clock(r.fk))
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
	eng := engine.New(be, engine.Log(r.log), engine.Clock(r.fk))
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
	gone := engine.New(&endsAtConflict{Backend: r.be}, engine.Log(r.log), engine.Clock(r.fk))
	h, err := shFlow.Start(r.ctx, gone, in{ID: "other"}, workflow.Key("k"))
	if !errors.Is(err, workflow.ErrKeyConflict) || h.Ref().ID != "" {
		t.Errorf("the run ended just after: %v, %v; want ErrKeyConflict and no run", h.Ref(), err)
	}
}

// endsAtConflict ends the run that holds a key right after a start was refused
// for it.
type endsAtConflict struct{ *memory.Backend }

func (b *endsAtConflict) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	cs, err := b.Backend.Create(ctx, runs...)
	if errors.Is(err, workflow.ErrKeyConflict) {
		if row, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key}); err == nil {
			_, _ = b.Cancel(ctx, row.ID)
		}
	}
	return cs, err
}
