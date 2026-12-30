package engine_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

var shPaid = workflow.NewSignal[string]("paid")

// shFlow waits for nothing, but takes a signal.
var shFlow = workflow.Define("sh", func(workflow.Ctx, in) (out, error) { return out{}, nil }, workflow.Accepts(shPaid))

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
