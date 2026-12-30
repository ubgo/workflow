package workflow_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// countAct is the action "a" of newer code, whose result is a number.
type countAct struct{}

func (countAct) Name() string                             { return "a" }
func (countAct) Keyed() bool                              { return true }
func (countAct) Run(context.Context, string) (int, error) { return 1, nil }

// A run that stopped on bytes it cannot read matches ErrDecode, and so does
// every run above it that stopped because of it.
func TestAChildsDecodeErrorIsItsParents(t *testing.T) {
	echo := func(_ context.Context, in string) (string, error) { return in, nil }
	word := workflow.NewSignal[string]("word")
	for name, c := range map[string]struct {
		number bool // the new code reads a number where the old one saved a text
		decode bool
	}{"a saved result": {true, true}, "another call": {false, false}} {
		st := journal.NewMemoryJournal()
		kid := func(old bool) workflow.Flow[string, string] {
			return workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
				switch {
				case old:
					_, _ = workflow.Do(ctx, "a", rvAct{"a", echo}, in)
				case c.number:
					_, _ = workflow.Do(ctx, "a", countAct{}, in)
				default:
					_, _ = workflow.Do(ctx, "b", rvAct{"b", echo}, in)
				}
				return workflow.Wait(ctx, "w", word)
			}, workflow.Accepts(word))
		}
		tree := func(old bool) workflow.Flow[string, string] {
			mid := workflow.Define("mid", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "kid", kid(old), in) })
			return workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "mid", mid, in) })
		}
		opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
		if _, err := workflow.RunInline(bg, tree(true), "x", opts...); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(name, err)
		}
		_, err := workflow.RunInline(bg, tree(false), "x", opts...)
		if !errors.Is(err, workflow.ErrChanged) || errors.Is(err, workflow.ErrDecode) != c.decode {
			t.Errorf("%s: %v matches ErrDecode %v, want %v", name, err, errors.Is(err, workflow.ErrDecode), c.decode)
		}
	}
}
