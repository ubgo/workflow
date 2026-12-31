package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// TestTheLinkOfACallInFlightDoesNotChange: the process dies while a refund is at work, and
// the next release gives it another link, or none. The refund would end with the old link,
// which undo and every reset read, so the run stops as changed and sends nothing. One that
// is over keeps the link it was saved with.
func TestTheLinkOfACallInFlightDoesNotChange(t *testing.T) {
	for name, c := range map[string]struct {
		before, after, over, changed bool
	}{
		"linked, as before":     {before: true, after: true},
		"no link, as before":    {},
		"the link is new":       {after: true, changed: true},
		"the link is gone":      {before: true, changed: true},
		"the link is new, over": {after: true, over: true},
	} {
		t.Run(name, func(t *testing.T) {
			store, sent, linked := journal.NewMemoryJournal(), 0, c.before
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			first := true
			fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
				if _, err := workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "c1", nil }); err != nil {
					return "", err
				}
				back := ctx
				if paid, _ := workflow.LastCall(ctx); linked {
					back = workflow.Compensating(ctx, paid)
				}
				if _, err := workflow.Run(back, "refund", func(ctx context.Context) (string, error) {
					if sent++; first && !c.over {
						stop()
						return "", ctx.Err()
					}
					return "r1", nil
				}); err != nil {
					return "", err
				}
				return workflow.Run(ctx, "mail", func(ctx context.Context) (string, error) {
					if first {
						stop()
						return "", ctx.Err()
					}
					return "sent", nil
				})
			})
			run := func(ctx context.Context) error {
				_, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o"))
				return err
			}
			if err := run(ctx); err == nil || sent != 1 {
				t.Fatalf("setting: %v after %d refunds", err, sent)
			}
			first, linked = false, c.after
			err := run(context.Background())
			if !c.changed {
				if err != nil {
					t.Fatalf("the run ended with %v", err)
				}
				return
			}
			if !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), "refund#0") || sent != 1 {
				t.Errorf("the run ended with %v after %d refunds, want ErrChanged that names refund#0 after 1", err, sent)
			}
		})
	}
}
