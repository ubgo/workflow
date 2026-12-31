package recorder_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
)

// closedCard sends a charge under its key and loses the reply, and then says no before
// it reads the key.
type closedCard struct{ tries atomic.Int32 }

func (*closedCard) Name() string { return "card.closed" }
func (*closedCard) Keyed() bool  { return true }
func (c *closedCard) Run(ctx context.Context, _ int) (int, error) {
	if c.tries.Add(1) > 1 {
		return 0, workflow.Permanent(errors.New("the customer is closed"))
	}
	workflow.CallKey(ctx)
	return 0, errors.New("reply lost")
}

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
				_, _ = workflow.Do(ctx, "closed", &closedCard{}, 1, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}))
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
				want, ok := map[string][2]bool{"unsure#0": {true, true}, "plain#0": {}, "closed#0": {true, false}}[c.Key]
				if !ok {
					continue
				}
				if seen++; c.Unknown != want[0] || c.Unsure != want[1] || !c.Finished() {
					t.Errorf("%s: %s, unknown %v, unsure %v; want %v", c.Key, c.Status, c.Unknown, c.Unsure, want)
				}
			}
			if seen != 3 {
				t.Fatalf("calls %+v", run.Calls)
			}
		})
	}
}
