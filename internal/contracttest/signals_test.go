package contracttest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// An answer the flow cannot read is refused and not kept: a right one after it is taken.
func TestAnAnswerTheFlowCannotRead(t *testing.T) {
	sig := workflow.NewSignal[int]("n")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", sig) }, workflow.Accepts(sig))
	st := journal.NewMemoryJournal()
	ans := `"abc"`
	run := func() (int, error) {
		return workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r"), workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
			return []byte(ans), nil
		}))
	}
	_, err := run()
	t.Log(err)
	ans = "7"
	if v, err := run(); err != nil || v != 7 {
		t.Errorf("a right answer after a wrong one: %d %v", v, err)
	}
	ans = `10 000`
	v, err := workflow.RunInline(bg, fl, 1, workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(ans), nil }))
	if err == nil {
		t.Errorf("the answer %q was read as %d", ans, v)
	}
}

// A null is a value of a Signal[any], for a Wait and in a Select.
func TestANullForASignalOfAny(t *testing.T) {
	sig := workflow.NewSignal[any]("n")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (any, error) { return workflow.Wait(ctx, "w", sig) }, workflow.Accepts(sig))
	_, err := workflow.RunInline(bg, fl, 1, workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte("null"), nil }))
	if err != nil {
		t.Fatal(strings.SplitN(err.Error(), "\n", 2)[0])
	}
	sel := workflow.Define("f", func(ctx workflow.Ctx, _ int) (bool, error) {
		return workflow.Select(ctx, "s", workflow.On(sig, func(_ workflow.Ctx, v any) (bool, error) { return v == nil, nil }))
	}, workflow.Accepts(sig))
	got, err := workflow.RunInline(bg, sel, 1, workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte("null"), nil }))
	if err != nil || !got {
		t.Fatalf("a null in a Select: %v %v", got, err)
	}
}

// An answer that comes when the time of its question is over is dropped, and the function
// is asked once more, about the next question. Nothing goes round for ever: neither by a
// clock that RunInline moves, nor by one that it waits for, as it does for the real one.
func TestAnAnswerAfterTheDeadline(t *testing.T) {
	sig := workflow.NewSignal[string]("ok")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (string, error) {
		v, err := workflow.Wait(ctx, "cheap", sig, workflow.Timeout(time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			v, err = workflow.Wait(ctx, "dear", sig)
			return "dear: " + v, err
		}
		return v, err
	}, workflow.Accepts(sig))
	fake := func() *clock.Fake { return clock.NewFake(startOf2026) }
	moved, waitedFor := fake(), fake()
	for name, c := range map[string]struct {
		clk     clock.Clock
		advance func(time.Duration)
	}{
		"a clock that RunInline moves":     {moved, moved.Advance},
		"a clock that RunInline waits for": {struct{ clock.Clock }{waitedFor}, waitedFor.Advance},
	} {
		t.Run(name, func(t *testing.T) {
			var asked []string
			out, err := workflow.RunInline(bg, fl, 1, workflow.Clock(c.clk), workflow.Answers(func(_ context.Context, w workflow.Waiting) ([]byte, error) {
				if asked = append(asked, w.Key); len(asked) > 5 {
					return nil, errors.New("asked again and again")
				}
				if w.Key == "cheap#0" {
					c.advance(time.Hour) // the person thinks until the time is over
				}
				return []byte(`"` + w.Key + `"`), nil
			}))
			if out != "dear: dear#0" || err != nil || !slices.Equal(asked, []string{"cheap#0", "dear#0"}) {
				t.Fatalf("%q %v, asked %v", out, err, asked)
			}
		})
	}
}

// takes runs before just ahead of the parent's first write that takes a signal.
type takes struct {
	journal.InlineStore
	before func()
}

func (b *takes) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	if f := b.before; f != nil && run == "p" && recs[0].Took != "" {
		b.before = nil
		f()
	}
	return b.InlineStore.Put(ctx, run, l, recs...)
}
