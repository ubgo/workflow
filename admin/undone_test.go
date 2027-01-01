package admin_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine/backend"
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

// A parcel failed, and its error names the charge that it left. Then the order gave the charge
// back. The saved error of the parcel stays as it is, so its page, the list of runs and the row of
// the call say beside it that some of it may be back. An error without such a list says no more.
func TestAnOldListOfWhatIsLeftIsShownWithADoubt(t *testing.T) {
	wd := newWorld(t)
	once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, o order) (receipt, error) {
		if _, err := workflow.Do(ctx, "card", payCard{}, o); err != nil {
			return receipt{}, err
		}
		return receipt{}, workflow.Permanent(errors.New("no courier goes there"))
	}, once)
	buy := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) {
		_, err := workflow.Call(ctx, "parcel", parcel, o)
		if err == nil {
			return receipt{}, errors.New("the parcel went out")
		}
		sent, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, sent), "refund", payCard{}, o); err != nil {
			return receipt{}, err
		}
		return receipt{}, errors.New("closed")
	}, once)
	eng := wd.serve(parcel, buy)
	h, err := buy.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	a := admin.New(eng)
	page, err := a.Runs(wd.ctx, backend.RunQuery{})
	if err != nil || len(page.Runs) != 2 {
		t.Fatalf("setting: %d runs, %v", len(page.Runs), err)
	}
	for _, r := range page.Runs {
		d, err := a.Run(wd.ctx, r.ID)
		if err != nil || d.Error == nil || r.Error == nil {
			t.Fatalf("setting: %s: %+v, %v", r.Flow, d.Error, err)
		}
		isOld := r.ID != h.Ref().ID
		if isOld != strings.Contains(d.Error.Message, "may still stand: card#0") {
			t.Fatalf("setting: the error of %s is %s", r.Flow, d.Error.Message)
		}
		for where, e := range map[string]*admin.Error{"its page": d.Error, "the list": r.Error} {
			if says := strings.Contains(e.Since, "may be back since"); says != isOld {
				t.Errorf("%s, %s: beside %q stands %q", r.Flow, where, e.Message, e.Since)
			}
		}
		for _, c := range d.Calls {
			if c.Key == "parcel#0" && (c.Error == nil || !strings.Contains(c.Error.Since, "may be back since")) {
				t.Errorf("the row of the call says %+v", c.Error)
			}
		}
	}
}
