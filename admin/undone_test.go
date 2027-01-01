package admin_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/journal"
)

// The card paid and the mail failed. Then somebody undid the order from another program. Its
// page says so beside the card, which still shows as done, and sends nobody to resume it.
func TestThePageOfARunTellsOfAnUndo(t *testing.T) {
	wd := newWorld(t)
	fl := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) {
		if _, err := workflow.Do(ctx, "card", payCard{}, o); err != nil {
			return receipt{}, err
		}
		return receipt{}, fmt.Errorf("the mail: %w", errors.New("no address"))
	}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	eng := wd.serve(fl)
	h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	a, id := admin.New(eng), h.Ref().ID
	d, err := a.Run(wd.ctx, id)
	if err != nil || d.Status != workflow.StatusFailed || d.UndoBegan || len(d.Calls) == 0 {
		t.Fatalf("setting: %s, undo %t, calls %v, %v", d.Status, d.UndoBegan, d.Calls, err)
	}
	v, err := wd.be.View(wd.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	mark := &journal.UndoMark{Whole: true, Calls: []journal.UndoneCall{{Identity: v.Records[0].Request}}}
	if _, err := wd.be.Inline().Begin(wd.ctx, journal.BeginRequest{Run: id, Operator: true, Undone: mark, Now: wd.clock.Now()}); err != nil {
		t.Fatal(err)
	}
	if d, err = a.Run(wd.ctx, id); err != nil || !d.UndoBegan || d.Advice == nil || !strings.HasPrefix(d.Advice.Summary, "An undo of this run began") {
		t.Fatalf("undo %t, advice %+v, %v", d.UndoBegan, d.Advice, err)
	}
	for _, s := range d.Advice.Steps {
		if s.Op == admin.OpResume {
			t.Errorf("the page sends somebody to resume it: %+v", s)
		}
	}
	if err := a.Resume(wd.ctx, id); err == nil {
		t.Error("the run was resumed behind the undo")
	}
}
