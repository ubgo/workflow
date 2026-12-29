package recorder_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
)

// The history tells a no that does not speak for an earlier try from a plain
// one, from the engine's notices as from its view of the run.
func TestAnUnsureNoIsRecorded(t *testing.T) {
	for _, observe := range []bool{true, false} {
		t.Run(map[bool]string{true: "by notices", false: "by a copy"}[observe], func(t *testing.T) {
			lost, no := errors.New("reply lost"), workflow.Permanent(errors.New("already refunded"))
			answers := map[string][]error{"unsure": {lost, no}, "plain": {no}}
			fl := workflow.Define("doubtful", func(ctx workflow.Ctx, _ int) (int, error) {
				for _, id := range []string{"unsure", "plain"} {
					_, _ = workflow.Run(ctx, id, func(context.Context) (int, error) {
						err := answers[id][0]
						answers[id] = answers[id][1:]
						return 0, err
					}, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}))
				}
				return 0, nil
			})
			r := newRig(t, rigOpts{observe: observe}, fl)
			h, err := fl.Start(r.ctx, r.eng, 1)
			if err != nil {
				t.Fatal(err)
			}
			for range 5 {
				r.settle()
				r.c.Advance(time.Second)
			}
			if observe {
				if err := r.rec.Flush(r.ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				r.once(r.reconciler())
			}
			run, seen := r.run(h.Ref().ID), 0
			for _, c := range run.Calls {
				want, ok := map[string]bool{"unsure#0": true, "plain#0": false}[c.Key]
				if !ok {
					continue
				}
				if seen++; c.Unknown != want || c.Unsure != want || !c.Finished() {
					t.Errorf("%s: %s, unknown %v, unsure %v; want %v", c.Key, c.Status, c.Unknown, c.Unsure, want)
				}
			}
			if seen != 2 {
				t.Fatalf("calls %+v", run.Calls)
			}
		})
	}
}
