package engine_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// An offer calls a test, and the test grows three samples for 14 days. One sample fails, and so
// the test and the offer do. A reset of the offer from its call with KeepDone starts the test
// again, and under it only the sample that failed: that one sleeps its 14 days again.
func TestKeepDoneHoldsBelowAChildThatStartsAgain(t *testing.T) {
	const grow = 14 * 24 * time.Hour
	for _, keep := range []bool{true, false} {
		r := newFakeRig(t)
		var mu sync.Mutex
		mended, grown, looked := false, map[string]int{}, map[string]time.Time{}
		sample := workflow.Define("kd-sample", func(ctx workflow.Ctx, v in) (out, error) {
			if err := workflow.Sleep(ctx, "grow", grow); err != nil {
				return out{}, err
			}
			return workflow.Run(ctx, "look", func(context.Context) (out, error) {
				mu.Lock()
				defer mu.Unlock()
				grown[v.ID]++
				looked[v.ID] = r.fk.Now()
				if v.ID == "b" && !mended {
					return out{}, workflow.Permanent(errors.New("the sample is spoiled"))
				}
				return out{N: 1}, nil
			})
		})
		lot := workflow.Define("kd-test", func(ctx workflow.Ctx, v in) (int, error) {
			g, err := workflow.Spawn(ctx, "samples", sample, []in{{ID: "a"}, {ID: "b"}, {ID: "c"}})
			if err != nil {
				return 0, err
			}
			all, err := workflow.Wait(ctx, "all", g.Done())
			if err == nil && all.Failed > 0 {
				err = errors.New("a sample failed")
			}
			return all.Succeeded, err
		})
		offer := workflow.Define("kd-offer", func(ctx workflow.Ctx, v in) (int, error) { return workflow.Call(ctx, "test", lot, v) })
		r.worker(r.eng, defs(sample, lot, offer))
		h, err := offer.Start(r.ctx, r.eng, in{ID: "o"})
		if err != nil {
			t.Fatal(err)
		}
		r.idle(r.eng)
		r.advance(grow)
		if got := r.status(h.Ref()); got != workflow.StatusFailed {
			t.Fatalf("keep %v: the offer is %s, want failed", keep, got)
		}
		mu.Lock()
		mended = true
		mu.Unlock()
		if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "test#0", KeepDone: keep}); err != nil {
			t.Fatal(err)
		}
		r.idle(r.eng)
		r.advance(grow)
		n, err := h.Result(r.ctx)
		if err != nil || n != 3 {
			t.Errorf("keep %v: the offer: %d, %v; want 3 samples", keep, n, err)
		}
		again := map[bool]int{true: 1, false: 2}[keep]
		mu.Lock()
		if grown["a"] != again || grown["b"] != 2 || grown["c"] != again {
			t.Errorf("keep %v: grown %v, want a and c %d times and b twice", keep, grown, again)
		}
		if want := epoch.Add(2 * grow); !looked["b"].Equal(want) {
			t.Errorf("keep %v: b was looked at again at %v, want %v", keep, looked["b"], want)
		}
		mu.Unlock()
	}
}
