package admin_test

import (
	"context"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// turned is a backend in which one run is in another generation than when it was made: with
// past, one that went on, and without it a later run with the id.
type turned struct {
	*memory.Backend
	id   workflow.RunID
	past bool
}

func (b turned) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	row, err := b.Backend.Get(ctx, ref)
	if row.ID == b.id {
		row.Instance, row.Generation = "now", 2
	}
	return row, err
}

func (b turned) View(ctx context.Context, id workflow.RunID) (journal.View, error) {
	v, err := b.Backend.View(ctx, id)
	if id == b.id {
		if b.past {
			v.Past = append(v.Past, journal.Stretch{Instance: v.Instance, Generation: 1, Attempt: 1, Continued: true})
		}
		v.Instance, v.Generation = "now", 2
	}
	return v, err
}

// A run id may be used again once its run is gone. The page of an old child does not link to
// the run that has its parent's id now.
func TestTheParentOfARunIsNotALaterRunWithItsID(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(parent, orderV1)
	h, err := parent.Start(wd.ctx, eng, order{ID: "p-1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	up := h.Ref().ID
	d, err := admin.New(eng).Run(wd.ctx, up)
	if err != nil || len(d.Children) != 1 {
		t.Fatalf("setting: %+v, %v", d.Children, err)
	}
	kid := d.Children[0].Run
	for name, tc := range map[string]struct {
		be   backend.Backend
		want workflow.RunID
	}{
		"the parent":                        {wd.be, up},
		"the parent in its next generation": {turned{wd.be, up, true}, up},
		"a later run with the parent's id":  {turned{wd.be, up, false}, ""},
	} {
		d, err := admin.New(engine.New(tc.be)).Run(wd.ctx, kid)
		if err != nil || d.Parent != tc.want || d.ID != kid {
			t.Errorf("%s: the page of %s links to %q, %v; want %q", name, d.ID, d.Parent, err, tc.want)
		}
	}
}
