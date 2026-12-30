package admin_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
)

// giver gives back a charge: keyed or not, and it ends as err says.
type giver struct {
	name  string
	keyed bool
	err   error
}

func (g giver) Name() string                                    { return g.name }
func (g giver) Keyed() bool                                     { return g.keyed }
func (g giver) Run(_ context.Context, _ order) (receipt, error) { return receipt{}, g.err }

// A failed run that gave something back is never told to reset from the call
// that failed, which is refused: it goes only forward (design 4.7).
func TestAdviceAfterACompensation(t *testing.T) {
	lost, no := errors.New("reply lost"), workflow.Permanent(errors.New("no"))
	for name, c := range map[string]struct {
		gave   []giver
		op     admin.Operation
		title  string
		detail string
	}{
		"given back":                {[]giver{{"refund", true, nil}}, "", "start a new run", "refund#0 gave back card#0"},
		"nobody knows":              {[]giver{{"refund", true, lost}}, admin.OpReset, "Reset it from refund#0", "under the same key"},
		"nobody knows, and no key":  {[]giver{{"refund", false, lost}}, "", "Check whether refund#0 happened", "sends no key"},
		"another was done after it": {[]giver{{"part", true, lost}, {"rest", true, nil}}, "", "Check whether part#0 happened", "not reset from it"},
		"the last nobody knows":     {[]giver{{"part", true, nil}, {"rest", true, lost}}, admin.OpReset, "Reset it from rest#0", "under the same key"},
		"it said no":                {[]giver{{"refund", true, no}}, admin.OpReset, "Reset it from the call that failed", "Preview the reset"},
	} {
		t.Run(name, func(t *testing.T) {
			wd := newWorld(t)
			once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
			fl := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) {
				if _, err := workflow.Do(ctx, "card", payCard{}, o); err != nil {
					return receipt{}, err
				}
				paid, _ := workflow.LastCall(ctx)
				for _, g := range c.gave {
					_, _ = workflow.Do(workflow.Compensating(ctx, paid), g.name, g, o, once)
				}
				return receipt{}, workflow.Permanent(errors.New("no courier"))
			})
			eng := wd.serve(fl)
			h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			wd.idle()
			d, err := admin.New(eng).Run(wd.ctx, h.Ref().ID)
			if err != nil || d.Status != workflow.StatusFailed || len(d.Advice.Steps) != 3 {
				t.Fatalf("%s %+v %v", d.Status, d.Advice, err)
			}
			if s := d.Advice.Steps[1]; s.Op != c.op || !strings.Contains(s.Title, c.title) || !strings.Contains(s.Detail, c.detail) {
				t.Fatalf("got %+v, want %q %q", s, c.title, c.detail)
			}
		})
	}
}
