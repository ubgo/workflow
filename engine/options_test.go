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
	"github.com/ubgo/workflow/memory"
)

// A worker that needs an ability its backend lacks takes no flow.
func TestNeedsRefusesABackendWithoutTheAbility(t *testing.T) {
	var n atomic.Int32
	fl := plain("needy", &n)
	eng := engine.New(noPrune{memory.New()})
	if err := eng.Worker(engine.Needs(backend.CapPrune)).Register(fl); !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("Register says %v, want ErrUnsupported", err)
	}
	if err := engine.New(memory.New()).Worker(engine.Needs(backend.CapPrune)).Register(fl); err != nil {
		t.Fatal(err)
	}
}

// forwardsHas says yes for the backend inside, but has only the methods every
// backend has.
type forwardsHas struct {
	backend.Backend
	inside *memory.Backend
}

func (f forwardsHas) Has(c backend.Capability) bool { return f.inside.Has(c) }

// Needs refuses a wrapper that claims what it cannot do, before the first run
// does.
func TestNeedsRefusesAWrapperWithoutTheMethods(t *testing.T) {
	var n atomic.Int32
	be := memory.New()
	for _, c := range []backend.Capability{backend.CapLimits, backend.CapQuery} {
		if err := engine.New(forwardsHas{be, be}).Worker(engine.Needs(c)).Register(plain("needy", &n)); !errors.Is(err, workflow.ErrUnsupported) {
			t.Errorf("%s: Register says %v, want ErrUnsupported", c, err)
		}
	}
}

// A kept key names its pruned run for as long as KeptKeys says, and is free
// for a new run after it.
func TestKeptKeysEnd(t *testing.T) {
	r := newFakeRig(t, engine.KeptKeys(2*time.Hour))
	var n atomic.Int32
	fl := plain("keeper", &n)
	r.worker(r.eng, defs(fl))
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("k"), workflow.KeepKey()); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	prune := func() {
		t.Helper()
		if _, err := r.eng.Prune(r.ctx, r.fk.Now(), 10); err != nil {
			t.Fatal(err)
		}
	}
	r.advance(time.Hour)
	prune()
	if err := r.eng.Cancel(r.ctx, fl.Key("k")); !errors.Is(err, workflow.ErrRunEnded) {
		t.Fatalf("an hour after the end the key says %v, want ErrRunEnded", err)
	}
	r.advance(2 * time.Hour)
	prune()
	if err := r.eng.Cancel(r.ctx, fl.Key("k")); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("three hours after the end the key says %v, want ErrNotFound", err)
	}
}

// A saved call made from a goroutine of the body's own fails the run. A test
// binary has the check on by itself; the option turns it on elsewhere.
func TestCheckGoroutines(t *testing.T) {
	r := newRig(t, engine.CheckGoroutines())
	fl := workflow.Define("strays", func(ctx workflow.Ctx, _ in) (out, error) {
		got := make(chan error)
		go func() {
			_, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { return 1, nil })
			got <- err
		}()
		return out{}, <-got
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("the run ended with %v, want ErrMisuse", err)
	}
}
