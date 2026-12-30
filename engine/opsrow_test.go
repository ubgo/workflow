package engine_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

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
