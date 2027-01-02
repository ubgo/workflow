package libtest_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// staleBank is a keyed charge with an undo. It declines until open is set.
type staleBank struct {
	open atomic.Bool
	mu   sync.Mutex
	took map[string]bool // the charges that stand, by key
	gave int
}

func (b *staleBank) Name() string  { return "stale-charge" }
func (b *staleBank) Keyed() bool   { return true }
func (b *staleBank) CanUndo() bool { return true }

func (b *staleBank) Run(ctx context.Context, v string) (string, error) {
	if !b.open.Load() {
		return "", workflow.Permanent(errors.New("the card is declined"))
	}
	key, _ := workflow.CallKey(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.took[key] = true
	return key, nil
}

func (b *staleBank) Undo(_ context.Context, _, charge string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.took[charge] {
		delete(b.took, charge)
		b.gave++
	}
	return nil
}

func (b *staleBank) counts() (standing, gave int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.took), b.gave
}

// staleRun is a run above a child that was repaired alone, and what a test does with it.
type staleRun struct {
	ctx   context.Context
	eng   *engine.Engine
	be    *memory.Backend
	bank  *staleBank
	h     workflow.Handle[int]
	leave workflow.Signal[string]
}

// staleRig has a parent in its second generation, and a detached child of the first one
// that was declined, told its parent that nothing is left, and was then reset alone: now it
// is done and its charge stands. The parent ends when it gets the signal.
func staleRig(t *testing.T, way string) (r staleRun) {
	t.Helper()
	be, _ := undoBackend(t)
	bank := &staleBank{took: map[string]bool{}}
	pay := workflow.Define("stale-pay", func(ctx workflow.Ctx, v string) (string, error) {
		return workflow.Do(ctx, "charge", bank, v)
	})
	leave := workflow.NewSignal[string]("leave")
	member := workflow.Define("stale-member", func(ctx workflow.Ctx, v string) (int, error) {
		if v == "a" {
			if way == "a call" {
				_, _ = workflow.Call(ctx, "pay", pay, v, workflow.Detach()) // it fails, and the member goes on
			} else {
				g, err := workflow.Spawn(ctx, "pay", pay, []string{v}, workflow.Detach())
				if err != nil {
					return 0, err
				}
				if _, err := workflow.Wait(ctx, "ended", g.Done()); err != nil {
					return 0, err
				}
			}
			return 0, workflow.Ref[string, int]("stale-member").ContinueAsNew(ctx, "b")
		}
		_, err := workflow.Wait(ctx, "leave", leave)
		return 1, err
	}, workflow.Accepts(leave))
	ctx, eng := undoEngine(t, be, member, pay)
	idle := func() {
		t.Helper()
		if err := eng.Idle(ctx); err != nil {
			t.Fatal(err)
		}
	}
	h, err := member.Start(ctx, eng, "a")
	if err != nil {
		t.Fatal(err)
	}
	idle()
	failed, err := eng.Query(ctx, backend.RunQuery{Flow: "stale-pay", Statuses: []journal.RunStatus{journal.RunFailed}})
	if err != nil || len(failed.Runs) != 1 {
		t.Fatalf("setting: the failed children are %+v, %v, want one", failed.Runs, err)
	}
	kid := workflow.RunRef{Flow: "stale-pay", ID: failed.Runs[0].ID}
	if n, _ := bank.counts(); n != 0 {
		t.Fatalf("setting: %d charges stand before the repair, want 0", n)
	}
	bank.open.Store(true)
	if err := eng.Reset(ctx, kid, journal.ResetRequest{From: "charge#0"}); err != nil {
		t.Fatalf("setting: the reset of the child alone: %v", err)
	}
	idle()
	status := func(ref workflow.RunRef) workflow.RunStatus {
		t.Helper()
		row, err := eng.Get(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		return row.Status
	}
	if got := status(kid); got != workflow.StatusDone {
		t.Fatalf("setting: the child is %s, want done", got)
	}
	if n, _ := bank.counts(); n != 1 {
		t.Fatalf("setting: %d charges stand after the repair, want 1", n)
	}
	if got := status(h.Ref()); got != workflow.StatusWaiting {
		t.Fatalf("setting: the parent is %s, want waiting", got)
	}
	return staleRun{ctx, eng, be, bank, h, leave}
}

// undo.Run of the parent gives the charge back, or says that it does not. A prune of the
// old generation must not turn that into silence.
func TestAPruneLosesNoChargeOfAChildThatWasRepairedAlone(t *testing.T) {
	for _, way := range []string{"a call", "a spawn"} {
		for _, pruned := range []bool{false, true} {
			name := way + ", kept"
			if pruned {
				name = way + ", pruned"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				r := staleRig(t, way)
				bank, h := r.bank, r.h
				store := r.be.Inline()
				if pruned {
					if _, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: time.Now().Add(time.Hour), N: 100}); err != nil {
						t.Fatal(err)
					}
					v, err := store.View(r.ctx, h.Ref().ID)
					if err != nil {
						t.Fatal(err)
					}
					if len(v.Past) != 1 || v.Past[0].Pruned == nil {
						t.Fatalf("setting: the first generation is not pruned: %+v", v.Past)
					}
				}
				if err := workflow.Send(r.ctx, r.eng, h.Ref(), r.leave, "end"); err != nil {
					t.Fatal(err)
				}
				if _, err := h.Result(r.ctx); err != nil {
					t.Fatal(err)
				}

				action, ok := undo.Undoable[string, string](bank)
				if !ok {
					t.Fatal("setting: the charge has no undo")
				}
				res, err := undo.Run(r.ctx, store, h.Ref().ID, []undo.Action{action})
				standing, gave := bank.counts()
				if !pruned && (err != nil || standing != 0 || gave != 1) {
					t.Fatalf("setting: without a prune undo gives the charge back: %+v, %v, %d stand", res, err, standing)
				}
				if err != nil && !errors.Is(err, undo.ErrNotCovered) {
					t.Fatalf("undo: %v", err)
				}
				if err == nil && standing != 0 {
					t.Fatalf("undo says that all is well (%+v), and %d charge still stands", res, standing)
				}
			})
		}
	}
}
