package admin_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/journal"
)

// A run stopped by a question about a child it has to make again is told to
// answer it, never to deploy old code or resume, which would stop it again.
func TestAdviceForAQuestionAboutAChild(t *testing.T) {
	wd := newWorld(t)
	// phase 0: the first attempt charges 90 and fails. phase 1: the second
	// charges 100, is reset while it runs, and gives back what it charged last.
	phase, reset := 0, func() error { return nil }
	charge := workflow.Define("charge", func(ctx workflow.Ctx, o order) (receipt, error) {
		q, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) { return fmt.Sprint(90 + 10*phase), nil }, workflow.ReadOnly())
		if err != nil {
			return receipt{}, err
		}
		r, err := workflow.Do(ctx, "card", payCard{}, order{ID: q})
		if err == nil && phase == 0 {
			err = workflow.Permanent(errors.New("no label"))
		}
		return r, err
	})
	pay := workflow.Define("pay", func(ctx workflow.Ctx, o order) (receipt, error) {
		r, err := workflow.Call(ctx, "charge", charge, o)
		if err != nil {
			return receipt{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Run(ctx, "courier", func(context.Context) (string, error) {
			return "", errors.Join(reset(), workflow.Permanent(errors.New("no courier")))
		}, workflow.ReadOnly()); err != nil {
			_, _ = workflow.Do(workflow.Compensating(ctx, paid), "back", payCard{}, o)
			return receipt{}, err
		}
		return r, nil
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) { return workflow.Call(ctx, "pay", pay, o) })
	outer := workflow.Define("month", func(ctx workflow.Ctx, o order) (receipt, error) { return workflow.Call(ctx, "order", fl, o) })
	parked := make(chan struct{}, 1) // the order waits for its payment
	wd.watch = func(o workflow.Observed) {
		if o.Flow == "order" && o.Status == workflow.StatusWaiting {
			select {
			case parked <- struct{}{}:
			default:
			}
		}
	}
	eng := wd.serve(charge, pay, fl, outer)
	h, err := outer.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	a := admin.New(eng)
	top, err := a.Run(wd.ctx, h.Ref().ID)
	if err != nil || len(top.Children) != 1 {
		t.Fatalf("%+v %v", top, err)
	}
	mid := workflow.RunRef{Flow: "order", ID: top.Children[0].Run}
	phase = 1
	select {
	case <-parked: // of the first attempt, unless its payment ended before it could wait
	default:
	}
	reset = func() error {
		select {
		case <-parked: // until then the order's own pass holds it
		case <-wd.ctx.Done():
			return wd.ctx.Err()
		}
		return eng.Reset(wd.ctx, mid, journal.ResetRequest{From: "pay#0"})
	}
	if err := eng.Reset(wd.ctx, h.Ref(), journal.ResetRequest{From: "order#0"}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	for _, id := range []workflow.RunID{mid.ID, h.Ref().ID} {
		d, err := a.Run(wd.ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if d.Error == nil || !strings.Contains(d.Error.Code, journal.CodeUnsettled) || d.Advice == nil {
			t.Fatalf("run %s: status %s, error %+v: no question", id, d.Status, d.Error)
		}
		if strings.Contains(d.Advice.Summary, "deployed") || !strings.Contains(d.Advice.Summary, "make a child again") {
			t.Errorf("run %s: %s", id, d.Advice.Summary)
		}
		var ops []admin.Operation
		for _, s := range d.Advice.Steps {
			ops = append(ops, s.Op)
		}
		want := "[reset cancel]"
		if id != mid.ID {
			want = "[ reset cancel]" // first the child, which has the question
			if d.Advice.Steps[0].Run != mid.ID || !strings.Contains(d.Advice.Steps[0].Title, "Answer it") {
				t.Errorf("first step %+v", d.Advice.Steps[0])
			}
		}
		if fmt.Sprint(ops) != want {
			t.Errorf("run %s: steps %v, want %s", id, ops, want)
		}
	}
	// The question names the way to what the child's child did. Somebody who may
	// not see the run in the middle reads none of its calls.
	path := "/runs/" + string(mid.ID)
	for _, hidden := range []string{"none", "pay"} {
		hd := hidesFlow(t, a, hidden)
		for _, s := range []string{
			do(t, hd, "GET", path+"/reset-plan?from=pay%230", "").Body.String(),
			do(t, hd, "POST", path+"/reset", `{"from":"pay#0"}`).Body.String(),
		} {
			if told := strings.Contains(s, "pay#0/charge#0"); told != (hidden == "none") || !told && !strings.Contains(s, "you may not see") {
				t.Errorf("runs of %s are hidden: %s", hidden, s)
			}
		}
	}
}

// payCard charges a card under a key.
type payCard struct{}

func (payCard) Name() string                                    { return "card" }
func (payCard) Keyed() bool                                     { return true }
func (payCard) Run(_ context.Context, o order) (receipt, error) { return receipt{OK: true}, nil }
