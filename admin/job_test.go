package admin_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/journal"
)

// A plain job that stopped is never told to resume, which the engine always
// refuses: the advice is the reset that works. One that may have done its
// work says so; one that said a definite no does not.
func TestAdviceForAPlainJob(t *testing.T) {
	for name, c := range map[string]struct {
		err     error
		unknown bool
	}{
		"no known result": {errors.New("reply lost"), true},
		"a definite no":   {workflow.Permanent(errors.New("no card on file")), false},
	} {
		t.Run(name, func(t *testing.T) {
			wd := newWorld(t)
			fail := true
			fl := workflow.Define("job", func(workflow.Ctx, order) (receipt, error) {
				if fail {
					return receipt{}, c.err
				}
				return receipt{OK: true}, nil
			}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
			eng := wd.serve(fl)
			h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			wd.idle()
			a := admin.New(eng)
			d, err := a.Run(wd.ctx, h.Ref().ID)
			if err != nil {
				t.Fatal(err)
			}
			if !d.Job || d.BodyUnknown != c.unknown || d.Advice == nil || strings.Contains(d.Advice.Summary, "may have happened") != c.unknown {
				t.Fatalf("job %v, may have happened %v, advice %+v; want %v", d.Job, d.BodyUnknown, d.Advice, c.unknown)
			}
			for _, s := range d.Advice.Steps {
				if s.Op == admin.OpResume {
					t.Errorf("advice to resume: %+v", s)
				}
			}
			if s := d.Advice.Steps[0]; s.Op != admin.OpReset || !strings.Contains(s.Title, journal.FromBody) {
				t.Fatalf("first step %+v", s)
			}
			if err := a.Resume(wd.ctx, d.ID); !errors.Is(err, workflow.ErrMisuse) {
				t.Fatalf("resume: %v", err)
			}
			fail = false
			if err := eng.Reset(wd.ctx, h.Ref(), journal.ResetRequest{From: journal.FromBody}); err != nil {
				t.Fatalf("the reset it advises: %v", err)
			}
			wd.idle()
			if d, err := a.Run(wd.ctx, d.ID); err != nil || d.Status != workflow.StatusDone || !d.Job || d.BodyUnknown || d.Advice != nil {
				t.Fatalf("after the reset %+v %v", d, err)
			}
		})
	}
	// a run with calls keeps its advice
	wd := newWorld(t)
	eng := wd.serve(failing)
	h, err := failing.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	if d, err := admin.New(eng).Run(wd.ctx, h.Ref().ID); err != nil || d.Job || d.Advice.Steps[0].Op != admin.OpResume {
		t.Fatalf("a run with calls: %+v %v", d, err)
	}
}
