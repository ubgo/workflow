package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// cutEnds is a backend whose settles fail with err while cut is set. From the first
// of them on it takes perGet to read a run.
type cutEnds struct {
	*memory.Backend
	cut, slow atomic.Bool
	err       error
	perGet    time.Duration
}

func (b *cutEnds) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	if b.slow.Load() {
		select {
		case <-time.After(b.perGet):
		case <-ctx.Done():
			return backend.RunRow{}, ctx.Err()
		}
	}
	return b.Backend.Get(ctx, ref)
}

func (b *cutEnds) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if b.cut.Load() {
		b.slow.Store(true)
		return nil, b.err
	}
	return b.Backend.Settle(ctx, l, s)
}

// The end of a run is cut off by the lease. Its log names the children it left
// only when enough of them are at work: a link stays when its child has ended,
// and nobody should be sent to cancel those, or children that are not its own to
// stop.
func TestTheLogNamesOnlyChildrenAtWork(t *testing.T) {
	late := context.DeadlineExceeded
	for name, c := range map[string]struct {
		ended, left int
		err         error
		opt         workflow.SpawnOption
		perGet      time.Duration // 0: a millisecond
		line        string        // what it says of the children at work; "": no line
	}{
		"all at work":         {left: 150, err: late, line: "100 or more"},
		"many ended before":   {ended: 1500, left: 120, err: late, line: "100 or more"},
		"too slow to count":   {left: 150, err: late, perGet: 50 * time.Millisecond, line: "not counted in time"},
		"all ended":           {ended: 150, err: late},
		"few left":            {ended: 60, left: 90, err: late},
		"detached":            {left: 150, err: late, opt: workflow.Detach()},
		"another store error": {left: 150, err: errors.New("the disk is full")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			be := &cutEnds{Backend: r.be, err: c.err, perGet: max(c.perGet, time.Millisecond)}
			eng := engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Lease(5*time.Second))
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
				if c.left > 0 {
					opts := []workflow.SpawnOption{workflow.CountsOnly()}
					if c.opt != nil {
						opts = append(opts, c.opt)
					}
					if _, err := workflow.Spawn(ctx, "stay", stay, make([]int, c.left), opts...); err != nil {
						return 0, err
					}
				}
				return workflow.Run(ctx, "last", func(context.Context) (int, error) { be.cut.Store(true); return 7, nil })
			})
			r.worker(eng, []workflow.Definition{parent, quick}, engine.Slots(8))
			h, err := parent.Start(r.ctx, eng, 0)
			if err != nil {
				t.Fatal(err)
			}
			if !within(25*time.Second, func() bool { return strings.Contains(r.log.String(), `"msg":"settle failed"`) }) {
				t.Fatalf("no settle was cut off; log:\n%s", r.log)
			}
			be.cut.Store(false)
			if got, err := h.Result(r.ctx); err != nil || got != 7 {
				t.Fatalf("the parent answered %d, %v", got, err)
			}
			look := time.Second // the engine looks for a tenth of the lease, beside the next pass
			if c.line != "" {
				look = 10 * time.Second
			}
			said := within(look, func() bool { return strings.Contains(r.log.String(), "the run may not be able to end") })
			if said != (c.line != "") {
				t.Errorf("the line was there: %v, want %q; log:\n%s", said, c.line, r.log)
			}
			if said && !strings.Contains(r.log.String(), `"at_work":"`+c.line+`","child_flows":["stay"]`) {
				t.Errorf("the line does not name the children at work; log:\n%s", r.log)
			}
		})
	}
}
