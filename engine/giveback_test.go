package engine_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

type traceKey struct{}

// failingReset is a backend whose Reset fails, after it ran before, and that
// keeps the ctx each give-back came with.
type failingReset struct {
	*memory.Backend
	before   func()
	giveBack []gaveBack
}

type gaveBack struct {
	trace   any
	err     error
	bounded bool
}

func (b *failingReset) Reset(ctx context.Context, _ workflow.RunID, _ journal.Lease, _ journal.ResetRequest) ([]journal.Change, error) {
	b.before()
	return nil, errors.Join(errReset, ctx.Err())
}

func (b *failingReset) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	_, bounded := ctx.Deadline()
	b.giveBack = append(b.giveBack, gaveBack{ctx.Value(traceKey{}), ctx.Err(), bounded})
	return b.Backend.Settle(ctx, l, s)
}

// The give-back of an operator's lease after a reset that failed carries the
// values of the caller's ctx, its trace, to the backend, also when that ctx
// ended meanwhile: then the give-back goes on, under a bound of its own.
func TestAnOperatorsGiveBackKeepsTheCallersValues(t *testing.T) {
	for _, ends := range []bool{false, true} {
		r := newRig(t)
		ctx, cancel := context.WithCancel(context.WithValue(r.ctx, traceKey{}, "trace-7"))
		defer cancel()
		b := &failingReset{Backend: r.be, before: func() {
			if ends {
				cancel()
			}
		}}
		eng := engine.New(b, engine.Log(r.log))
		fl := workflow.Define("give-back", func(workflow.Ctx, in) (out, error) { return out{}, nil })
		h, err := fl.Start(r.ctx, eng, in{ID: "a"}) // no worker: the give-back is the only settle
		if err != nil {
			t.Fatal(err)
		}
		if err := eng.Reset(ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, errReset) || errors.Is(err, context.Canceled) != ends {
			t.Fatalf("the reset: %v", err)
		}
		if want := (gaveBack{trace: "trace-7", bounded: true}); len(b.giveBack) != 1 || b.giveBack[0] != want {
			t.Errorf("caller's ctx ended %v: the backend saw the give-backs %+v, want one %+v", ends, b.giveBack, want)
		}
		if s := r.status(h.Ref()); s != journal.RunQueued {
			t.Errorf("caller's ctx ended %v: the run is %s, want it back in the queue", ends, s)
		}
	}
}
