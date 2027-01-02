package contracttest

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// TestAStoppedRunWithABranchAtWorkIsNotDone: the body returns as the host stops the pass, while a
// branch that nobody asked for computes before its call. The run is given back, and the next pass
// makes the call. It neither ends done without the call nor stops as changed.
func TestAStoppedRunWithABranchAtWorkIsNotDone(t *testing.T) {
	for _, c := range []struct {
		name  string
		saved bool // an earlier pass saved the branch's first call, so the stopped one has yet to reach it
	}{{"a call that was never made", false}, {"a saved call that was not reached", true}} {
		t.Run(c.name, func(t *testing.T) {
			over := make(chan struct{})
			pass, mails, first := 0, 0, 0
			stuckIn := 1
			if c.saved {
				stuckIn = 2
			}
			var stop context.CancelFunc
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
				pass++
				now := pass
				workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
					if c.saved && now == 1 {
						if _, err := workflow.Run(ctx, "first", func(context.Context) (int, error) { first++; stop(); return 1, nil }); err != nil {
							return 0, err
						}
					}
					if now == stuckIn {
						<-over
					}
					if c.saved && now > 1 {
						if _, err := workflow.Run(ctx, "first", func(context.Context) (int, error) { first++; return 1, nil }); err != nil {
							return 0, err
						}
					}
					return workflow.Run(ctx, "mail", func(context.Context) (int, error) { mails++; return 1, nil })
				})
				if now == stuckIn {
					stop()
				}
				return 7, nil
			})
			st := journal.NewMemoryJournal()
			run := func() (int, error) {
				var ctx context.Context
				ctx, stop = context.WithCancel(t.Context())
				defer stop()
				return workflow.RunInline(ctx, fl, 0, workflow.Store(st), workflow.RunIDOf("r"), workflow.Grace(shortGrace))
			}
			for pass < stuckIn {
				before := pass
				if out, err := run(); !errors.Is(err, context.Canceled) {
					t.Errorf("the stopped pass %d: %d, %v; want that it was stopped", pass, out, err)
				}
				if pass == before {
					t.Fatal("setting: the body did not run")
				}
			}
			close(over)
			if out, err := run(); err != nil || out != 7 {
				t.Errorf("the next pass: %d, %v; want 7", out, err)
			}
			if mails != 1 || c.saved && first != 1 {
				t.Errorf("the mail was sent %d times and the first call made %d times, want once", mails, first)
			}
		})
	}
}
