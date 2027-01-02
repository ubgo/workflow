package engine_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

type traceKey struct{}

// gaveBack is what the ctx of a give-back carried.
type gaveBack struct {
	trace   any
	err     error
	bounded bool
}

// The give-back of an operator's lease after a reset that failed carries the
// values of the caller's ctx, its trace, to the backend, also when that ctx
// ended meanwhile: then the give-back goes on, under a bound of its own.
func TestAnOperatorsGiveBackKeepsTheCallersValues(t *testing.T) {
	for _, ends := range []bool{false, true} {
		r := newRig(t)
		ctx, cancel := context.WithCancel(context.WithValue(r.ctx, traceKey{}, "trace-7"))
		defer cancel()
		var mu sync.Mutex
		var got []gaveBack
		be := &hooked{
			Backend: r.be,
			reset: func(ctx context.Context, _ workflow.RunID, _ journal.Lease, _ journal.ResetRequest) ([]journal.Change, error) {
				if ends {
					cancel()
				}
				return nil, errors.Join(errReset, ctx.Err())
			},
			settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
				_, bounded := ctx.Deadline()
				mu.Lock()
				got = append(got, gaveBack{ctx.Value(traceKey{}), ctx.Err(), bounded})
				mu.Unlock()
				return r.be.Settle(ctx, l, s)
			},
		}
		eng := r.engineOn(be)
		fl := workflow.Define("give-back", func(workflow.Ctx, in) (out, error) { return out{}, nil })
		h, err := fl.Start(r.ctx, eng, in{ID: "a"}) // no worker: the give-back is the only settle
		if err != nil {
			t.Fatal(err)
		}
		if err := eng.Reset(ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, errReset) || errors.Is(err, context.Canceled) != ends {
			t.Fatalf("the reset: %v", err)
		}
		mu.Lock()
		if want := (gaveBack{trace: "trace-7", bounded: true}); len(got) != 1 || got[0] != want {
			t.Errorf("caller's ctx ended %v: the backend saw the give-backs %+v, want one %+v", ends, got, want)
		}
		mu.Unlock()
		if s := r.status(h.Ref()); s != journal.RunQueued {
			t.Errorf("caller's ctx ended %v: the run is %s, want it back in the queue", ends, s)
		}
	}
}
