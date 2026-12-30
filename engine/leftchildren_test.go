package engine_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// cutEnds is a backend whose settles take longer than the lease while cut is set.
type cutEnds struct {
	*memory.Backend
	cut atomic.Bool
}

func (b *cutEnds) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if b.cut.Load() {
		return nil, context.DeadlineExceeded
	}
	return b.Backend.Settle(ctx, l, s)
}

// The end of a run is cut off by the lease. Its log blames the children it left
// only when enough of them are at work: a link stays when its child has ended,
// and nobody should be sent to cancel those.
func TestTheLogBlamesOnlyChildrenAtWork(t *testing.T) {
	const n = 150
	for name, c := range map[string]struct{ kids, ended int }{
		"all at work":        {kids: n},
		"all ended":          {kids: n, ended: n},
		"few are at work":    {kids: n, ended: 60},
		"few, and all at it": {kids: 99},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			be := &cutEnds{Backend: r.be}
			eng := engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Lease(time.Second))
			quick := workflow.Define("quick", func(_ workflow.Ctx, i int) (int, error) { return i, nil })
			stay := workflow.Define("stay", func(_ workflow.Ctx, i int) (int, error) { return i, nil }) // no worker has it
			parent := workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
				if c.ended > 0 {
					g, err := workflow.Spawn(ctx, "quick", quick, make([]int, c.ended), workflow.CountsOnly())
					if err != nil {
						return 0, err
					}
					if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
						return 0, err
					}
				}
				if left := c.kids - c.ended; left > 0 {
					if _, err := workflow.Spawn(ctx, "stay", stay, make([]int, left), workflow.CountsOnly()); err != nil {
						return 0, err
					}
				}
				return workflow.Run(ctx, "last", func(context.Context) (int, error) { be.cut.Store(true); return 7, nil })
			})
			r.worker(eng, []workflow.Definition{parent, quick})
			h, err := parent.Start(r.ctx, eng, 0)
			if err != nil {
				t.Fatal(err)
			}
			for !strings.Contains(r.log.String(), `"msg":"settle failed"`) {
				select {
				case <-r.ctx.Done():
					t.Fatalf("no settle was cut off; log:\n%s", r.log)
				case <-time.After(10 * time.Millisecond):
				}
			}
			be.cut.Store(false)
			if got, err := h.Result(r.ctx); err != nil || got != 7 {
				t.Fatalf("the parent answered %d, %v", got, err)
			}
			said, want := strings.Contains(r.log.String(), "the run cannot end"), c.kids-c.ended >= 100
			if said != want {
				t.Errorf("%d of %d children ended: the line was there: %v, want %v; log:\n%s", c.ended, c.kids, said, want, r.log)
			}
		})
	}
}
