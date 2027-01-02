package outboxtest

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestAFlowsCtxWritesNoEntry: what a body does with a flow's own Ctx is done again by
// every pass, so Start refuses it, and so do Write and Requeue.
func TestAFlowsCtxWritesNoEntry(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		input := order{Test: t.Name(), ID: "x"}
		tx, err := r.st.DB().BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		// after a saved call, so that the body is not that of a plain job
		inABody := func(ask func(ctx context.Context) error) error {
			fl := workflow.Define("asks-in-its-body", func(ctx workflow.Ctx, _ string) (string, error) {
				if _, err := workflow.Run(ctx, "one", func(context.Context) (int, error) { return 0, nil }); err != nil {
					return "", err
				}
				return "", ask(ctx)
			})
			_, err := workflow.RunInline(r.ctx, fl, "")
			return err
		}
		for what, ask := range map[string]func(ctx context.Context) error{
			"Start": func(ctx context.Context) error { _, err := ship.Start(ctx, r.eng, input); return err },
			"Write": func(ctx context.Context) error { _, err := outbox.Write(ctx, r.ob, tx, ship, input); return err },
			"Requeue": func(ctx context.Context) error {
				if err := r.ob.Requeue(ctx, "none"); !errors.Is(err, workflow.ErrNotFound) {
					return err
				}
				return nil // it looked for the entry
			},
		} {
			if err := inABody(ask); !errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("%s with a flow's Ctx: %v; want ErrMisuse", what, err)
			}
		}
		if _, err := outbox.Write(r.ctx, r.ob, tx, ship, input); err != nil {
			t.Errorf("Write with a plain ctx: %v", err)
		}
	})
}
