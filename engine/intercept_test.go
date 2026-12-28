package engine_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var errBlocked = errors.New("blocked by policy")

var icChild = workflow.Define("ic-child", func(ctx workflow.Ctx, in order) (receipt, error) { return receipt{Total: 1}, nil })

var icParent = workflow.Define("ic-parent", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Call(ctx, "child", icChild, in)
})

// TestStartInterceptors: a refusal stops a Start, and a Call's child passes
// through the interceptors too.
func TestStartInterceptors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	seen := map[string]int{}
	refuse := func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		seen[r.Flow]++
		if r.Flow == "smoke-child" {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, r)
	}
	eng := engine.New(memory.New(), engine.Poll(20*time.Millisecond), engine.InterceptStart(refuse))
	w := eng.Worker()
	if err := w.Register(icParent, icChild); err != nil {
		t.Fatal(err)
	}
	go func() { _ = w.Start(ctx) }()
	if _, err := child.Start(ctx, eng, order{ID: "x"}); !errors.Is(err, errBlocked) {
		t.Fatalf("start: %v, want the refusal", err)
	}
	h, err := icParent.Start(ctx, eng, order{ID: "o"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if seen["ic-parent"] != 1 || seen["ic-child"] != 1 {
		t.Fatalf("interceptors saw %v, want the parent's start and its child's once each", seen)
	}
}

// TestFeatures: memory says what it has; the engine passes it on.
func TestFeatures(t *testing.T) {
	f := engine.New(memory.New()).Features()
	for _, x := range []journal.Feature{journal.Schedules, journal.InstantWake, journal.RunHistory} {
		if !f.Has(x) {
			t.Errorf("features %v lack %s", f, x)
		}
	}
	if f.Has(journal.Durable) || f.Has(journal.MultiNode) {
		t.Errorf("memory claims %v", f)
	}
}
