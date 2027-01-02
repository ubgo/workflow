package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// repairBank is a keyed charge. It declines until open is set.
type repairBank struct {
	open atomic.Bool
	mu   sync.Mutex
	took map[string]bool // the charges that stand, by key
}

func (b *repairBank) Name() string { return "charge-card" }
func (b *repairBank) Keyed() bool  { return true }

func (b *repairBank) Run(ctx context.Context, v in) (string, error) {
	if !b.open.Load() {
		return "", workflow.Permanent(errors.New("the card is declined"))
	}
	key, _ := workflow.CallKey(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.took[key] = true
	return key, nil
}

func (b *repairBank) standing() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.took)
}

// repairedRig has a parent in its second generation, and a detached child of the first one
// that was declined, told its parent that nothing is left, and was then reset alone: now it
// is done and its charge stands. The parent ends when it gets the signal: with a clear no
// when it says "fail".
func repairedRig(t *testing.T, way string) (r *rig, bank *repairBank, h workflow.Handle[out], leave workflow.Signal[string]) {
	t.Helper()
	r = newRig(t)
	bank = &repairBank{took: map[string]bool{}}
	pay := workflow.Define("rc-pay", func(ctx workflow.Ctx, v in) (string, error) {
		return workflow.Do(ctx, "charge", bank, v)
	})
	leave = workflow.NewSignal[string]("leave")
	member := workflow.Define("rc-member", func(ctx workflow.Ctx, v in) (out, error) {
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
			return out{}, workflow.Ref[in, out]("rc-member").ContinueAsNew(ctx, in{ID: "b"})
		}
		how, err := workflow.Wait(ctx, "leave", leave)
		if err == nil && how == "fail" {
			err = workflow.Permanent(errors.New("the member is gone"))
		}
		return out{N: 1}, err
	}, workflow.Accepts(leave))
	r.worker(r.eng, defs(member, pay))
	h, err := member.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	kid := r.failedOf("rc-pay")
	if n := bank.standing(); n != 0 {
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
	if n := bank.standing(); n != 1 {
		t.Fatalf("setting: %d charges stand after the repair, want 1", n)
	}
	if got := r.status(h.Ref()); got != workflow.StatusWaiting {
		t.Fatalf("setting: the parent is %s, want waiting", got)
	}
	return r, bank, h, leave
}

// The error of the parent does not say "permanent" while a charge below it stands.
func TestTheErrorOfAParentKnowsTheChildRepairedAlone(t *testing.T) {
	for _, way := range []string{"a call", "a spawn"} {
		t.Run(way, func(t *testing.T) {
			t.Parallel()
			r, bank, h, leave := repairedRig(t, way)
			if err := workflow.Send(r.ctx, r.eng, h.Ref(), leave, "fail"); err != nil {
				t.Fatal(err)
			}
			_, err := h.Result(r.ctx)
			if err == nil {
				t.Fatal("setting: the parent did not fail")
			}
			if n := bank.standing(); n != 1 {
				t.Fatalf("setting: %d charges stand, want 1", n)
			}
			if workflow.IsPermanent(err) || !strings.Contains(err.Error(), "may still stand: ") || !strings.Contains(err.Error(), "undo.Plan") {
				t.Fatalf("a charge below the parent stands, and its error says that it is a clear no: permanent %v, %v", workflow.IsPermanent(err), err)
			}
		})
	}
}

// The word of a child goes up: a run that ended told its caller with it. So the repair of the
// child reaches the error of each run above that failed already, and the end of the one that
// lives on.
func TestTheRunsAboveHearOfAChildRepairedAlone(t *testing.T) {
	r := newRig(t)
	bank := &repairBank{took: map[string]bool{}}
	pay := workflow.Define("ra-pay", func(ctx workflow.Ctx, v in) (string, error) { return workflow.Do(ctx, "charge", bank, v) })
	member := workflow.Define("ra-member", func(ctx workflow.Ctx, v in) (out, error) {
		if v.ID == "a" {
			_, _ = workflow.Call(ctx, "pay", pay, v, workflow.Detach()) // it fails, and the member goes on
			return out{}, workflow.Ref[in, out]("ra-member").ContinueAsNew(ctx, in{ID: "b"})
		}
		return out{}, workflow.Permanent(errors.New("the member is gone"))
	})
	leave := workflow.NewSignal[string]("leave")
	club := workflow.Define("ra-club", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Call(ctx, "member", member, v)
		if !workflow.IsPermanent(err) {
			t.Errorf("setting: the club hears %v, want a clear no", err)
		}
		if _, werr := workflow.Wait(ctx, "leave", leave); werr != nil {
			return out{}, werr
		}
		return out{}, err
	}, workflow.Accepts(leave))
	r.worker(r.eng, defs(club, member, pay))
	h, err := club.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	gone, kid := r.failedOf("ra-member"), r.failedOf("ra-pay")
	knows := func(who string, err error) {
		t.Helper()
		if err == nil || workflow.IsPermanent(err) || !strings.Contains(err.Error(), "undo.Plan") {
			t.Errorf("%s: permanent %v, %v; want no clear no, and the way to ask", who, workflow.IsPermanent(err), err)
		}
	}
	if _, err := member.Attach(r.eng, gone).Result(r.ctx); !workflow.IsPermanent(err) {
		t.Fatalf("setting: the member before the repair: %v", err)
	}

	bank.open.Store(true)
	if err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: "charge#0"}); err != nil {
		t.Fatalf("setting: the reset of the child alone: %v", err)
	}
	r.idle(r.eng)
	if n := bank.standing(); n != 1 {
		t.Fatalf("setting: %d charges stand after the repair, want 1", n)
	}
	_, err = member.Attach(r.eng, gone).Result(r.ctx)
	knows("the member, which had ended", err)
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), leave, "now"); err != nil {
		t.Fatal(err)
	}
	_, err = h.Result(r.ctx)
	knows("the club, which ended later", err)
}
