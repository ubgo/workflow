package engine_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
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

func (b *staleBank) Run(ctx context.Context, v in) (string, error) {
	if !b.open.Load() {
		return "", workflow.Permanent(errors.New("the card is declined"))
	}
	key, _ := workflow.CallKey(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.took[key] = true
	return key, nil
}

func (b *staleBank) Undo(_ context.Context, _ in, charge string) error {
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

// staleRig has a parent in its second generation, and a detached child of the first one
// that was declined, told its parent that nothing is left, and was then reset alone: now it
// is done and its charge stands. The parent ends when it gets the signal.
func staleRig(t *testing.T, way string) (r *rig, bank *staleBank, h workflow.Handle[out], leave workflow.Signal[string]) {
	t.Helper()
	r = newRig(t)
	bank = &staleBank{took: map[string]bool{}}
	pay := workflow.Define("stale-pay", func(ctx workflow.Ctx, v in) (string, error) {
		return workflow.Do(ctx, "charge", bank, v)
	})
	leave = workflow.NewSignal[string]("leave")
	member := workflow.Define("stale-member", func(ctx workflow.Ctx, v in) (out, error) {
		if v.ID == "a" {
			if way == "a call" {
				_, _ = workflow.Call(ctx, "pay", pay, v, workflow.Detach()) // it fails, and the member goes on
			} else {
				g, err := workflow.Spawn(ctx, "pay", pay, []in{v}, workflow.Detach())
				if err != nil {
					return out{}, err
				}
				if _, err := workflow.Wait(ctx, "ended", g.Done()); err != nil {
					return out{}, err
				}
			}
			return out{}, workflow.Ref[in, out]("stale-member").ContinueAsNew(ctx, in{ID: "b"})
		}
		_, err := workflow.Wait(ctx, "leave", leave)
		return out{N: 1}, err
	}, workflow.Accepts(leave))
	r.worker(r.eng, defs(member, pay))
	h, err := member.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	kid := r.failedOf("stale-pay")
	if n, _ := bank.counts(); n != 0 {
		t.Fatalf("setting: %d charges stand before the repair, want 0", n)
	}
	bank.open.Store(true)
	if err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: "charge#0"}); err != nil {
		t.Fatalf("setting: the reset of the child alone: %v", err)
	}
	r.idle(r.eng)
	if got := r.status(kid); got != workflow.StatusDone {
		t.Fatalf("setting: the child is %s, want done", got)
	}
	if n, _ := bank.counts(); n != 1 {
		t.Fatalf("setting: %d charges stand after the repair, want 1", n)
	}
	if got := r.status(h.Ref()); got != workflow.StatusWaiting {
		t.Fatalf("setting: the parent is %s, want waiting", got)
	}
	return r, bank, h, leave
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
				r, bank, h, leave := staleRig(t, way)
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
				if err := workflow.Send(r.ctx, r.eng, h.Ref(), leave, "end"); err != nil {
					t.Fatal(err)
				}
				if _, err := h.Result(r.ctx); err != nil {
					t.Fatal(err)
				}

				action, ok := undo.Undoable[in, string](bank)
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
