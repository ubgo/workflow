package sentry_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// A run cancelled while a pass runs it is no failure, even when that pass
// then fails: the store ends the run cancelled, and the notice says so. The
// same run, not cancelled, is reported once.
func TestCancelledWhileRunningIsNoFailure(t *testing.T) {
	for _, c := range []struct {
		name   string
		cancel bool
		status workflow.RunStatus
		events int
	}{
		{"cancelled", true, workflow.StatusCancelled, 0},
		{"left alone", false, workflow.StatusFailed, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			rep, tr := started(t)
			eng := engine.New(memory.New(), engine.Poll(5*time.Millisecond), engine.Observe(rep.Observer()))
			entered, goOn := make(chan struct{}), make(chan struct{})
			fl := workflow.Define("midway", func(ctx workflow.Ctx, in card) (string, error) {
				if _, err := workflow.Run(ctx, "work", func(context.Context) (int, error) {
					close(entered)
					<-goOn
					return 1, nil
				}); err != nil {
					return "", err
				}
				return "", errors.New("down")
			})
			w := eng.Worker()
			if err := w.Register(fl); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- w.Start(ctx) }()
			h, err := fl.Start(ctx, eng, card{})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("the run never started")
			}
			if c.cancel {
				if err := eng.Cancel(ctx, h.Ref()); err != nil {
					t.Fatal(err)
				}
			}
			close(goOn)
			if err := w.Idle(ctx); err != nil {
				t.Fatal(err)
			}
			if row, err := eng.Get(ctx, h.Ref()); err != nil || row.Status != c.status {
				t.Fatalf("the run is %s (%v), want %s", row.Status, err, c.status)
			}
			if ev := flushed(t, rep, tr); len(ev) != c.events {
				t.Errorf("%d events, want %d: %v", len(ev), c.events, ev)
			}
			if err := w.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
