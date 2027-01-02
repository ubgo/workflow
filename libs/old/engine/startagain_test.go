package engine_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// rsStart is an action that starts the letter under its key.
type rsStart struct {
	work func(context.Context, in) (string, error)
}

func (rsStart) Name() string                                    { return "rs-start" }
func (rsStart) Keyed() bool                                     { return true }
func (a rsStart) Run(ctx context.Context, v in) (string, error) { return a.work(ctx, v) }

// A reset makes the call again that started a run and sent a signal, both without a key. An
// action with the same input finds that run and sends nothing. A Run function has a new key
// at each reset, so it starts a second run and sends a second time, as the comments of
// Flow.Start and Send say.
func TestAResetMakesTheStartInARunAgain(t *testing.T) {
	for way, want := range map[string]int{"Do": 1, "Run": 2} {
		t.Run(way, func(t *testing.T) {
			r := newRig(t)
			hint := workflow.NewSignal[string]("rs-hint")
			letter := workflow.Define("rs-letter", func(ctx workflow.Ctx, v in) (out, error) {
				return out{N: 1}, nil
			})
			desk := workflow.Define("rs-desk", func(ctx workflow.Ctx, v in) (out, error) {
				_, err := workflow.Wait(ctx, "never", workflow.NewSignal[string]("rs-never"))
				return out{}, err
			}, workflow.Accepts(hint, workflow.NewSignal[string]("rs-never")))
			deskRun, err := desk.Start(r.ctx, r.eng, in{ID: "desk"})
			if err != nil {
				t.Fatal(err)
			}
			work := func(ctx context.Context, v in) (string, error) {
				h, err := letter.Start(ctx, r.eng, v)
				if err != nil {
					return "", err
				}
				return string(h.Ref().ID), workflow.Send(ctx, r.eng, deskRun.Ref(), hint, "a letter goes out")
			}
			order := workflow.Define("rs-order", func(ctx workflow.Ctx, v in) (out, error) {
				var err error
				if way == "Do" {
					_, err = workflow.Do(ctx, "letter", rsStart{work}, v)
				} else {
					_, err = workflow.Run(ctx, "letter", func(ctx context.Context) (string, error) { return work(ctx, v) })
				}
				if err != nil {
					return out{}, err
				}
				return workflow.Run(ctx, "ship", func(context.Context) (out, error) {
					return out{}, workflow.Permanent(errors.New("no courier"))
				})
			})
			r.worker(r.eng, defs(order, letter, desk))
			h, err := order.Start(r.ctx, r.eng, in{ID: "7"})
			if err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)

			// The setting: the order failed after one letter and one signal.
			if got := r.status(h.Ref()); got != workflow.StatusFailed {
				t.Fatalf("setting: the order is %s, want failed", got)
			}
			if n := len(r.runsOf("rs-letter")); n != 1 {
				t.Fatalf("setting: %d letters before the reset, want 1", n)
			}
			if _, kept := r.signals(deskRun.Ref()); len(kept) != 1 {
				t.Fatalf("setting: the desk has %d signals before the reset, want 1", len(kept))
			}

			if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			if n := len(r.runsOf("rs-letter")); n != want {
				t.Errorf("%d letters after a reset with the same input, want %d", n, want)
			}
			if _, kept := r.signals(deskRun.Ref()); len(kept) != want {
				t.Errorf("the desk has %d signals after the reset, want %d", len(kept), want)
			}
		})
	}
}
