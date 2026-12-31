package contracttest

import (
	"context"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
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
