package contracttest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// RunInline waits for a retry's backoff, as it says, also on a run with a Store, where a
// sleep alone makes it return ErrWaiting, and also when a sleep or a deadline of the body is
// over before the backoff of a branch.
func TestABackoffIsWaitedForBesideAShorterWait(t *testing.T) {
	yes := workflow.NewSignal[string]("yes")
	for name, beside := range map[string]func(workflow.Ctx) error{
		"alone":                  func(workflow.Ctx) error { return nil },
		"beside a shorter sleep": func(ctx workflow.Ctx) error { return workflow.Sleep(ctx, "nap", time.Second) },
		"beside two short sleeps": func(ctx workflow.Ctx) error {
			return errors.Join(workflow.Sleep(ctx, "nap", time.Second), workflow.Sleep(ctx, "nap", time.Second))
		},
		"beside a wait whose time is over before": func(ctx workflow.Ctx) error {
			if _, err := workflow.Wait(ctx, "yes", yes, workflow.Timeout(time.Second)); !errors.Is(err, workflow.ErrTimeout) {
				return errors.Join(errors.New("the wait has to run out of time"), err)
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			tries := 0
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
				b := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
					return workflow.Run(ctx, "flaky", func(context.Context) (int, error) {
						if tries++; tries == 1 {
							return 0, errors.New("down")
						}
						return 7, nil
					}, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Minute}))
				})
				if err := beside(ctx); err != nil {
					return 0, err
				}
				return b.Get(ctx)
			}, workflow.Accepts(yes))

			// RunInline moves a clock.Setter and never returns early for a wait: this one it
			// waits for, as for the real one, and somebody else moves it.
			fake := clock.NewFake(startOf2026)
			go func() {
				for fake.BlockUntil(t.Context(), 1) == nil {
					fake.Advance(time.Second)
				}
			}()
			out, err := workflow.RunInline(bg, fl, 1, workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r"), workflow.Clock(struct{ clock.Clock }{fake}))
			if err != nil || out != 7 || tries != 2 {
				t.Errorf("%d, %v after %d tries, want 7 after 2", out, err, tries)
			}
		})
	}
}
