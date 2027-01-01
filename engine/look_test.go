package engine_test

import (
	"errors"
	"testing"

	"github.com/ubgo/workflow"
)

// A look for a signal, which ends at once, takes one that was kept in the same moment.
// The fake clock stands still, so the signal, the pass and the look have one time.
func TestALookTakesASignalOfTheSameMoment(t *testing.T) {
	paid := workflow.NewSignal[int]("paid")
	look := func(ctx workflow.Ctx, opts ...workflow.WaitOption) (out, error) {
		n, err := workflow.Wait(ctx, "look", paid, append(opts, workflow.Timeout(-1))...)
		return out{N: n}, err
	}
	for name, body := range map[string]func(workflow.Ctx, in) (out, error){
		"wait":               func(ctx workflow.Ctx, _ in) (out, error) { return look(ctx) },
		"wait since reached": func(ctx workflow.Ctx, _ in) (out, error) { return look(ctx, workflow.SinceReached()) },
		"select": func(ctx workflow.Ctx, _ in) (out, error) {
			return workflow.Select(ctx, "look",
				workflow.On(paid, func(_ workflow.Ctx, n int) (out, error) { return out{N: n}, nil }),
				workflow.OnTimeout(0, func(workflow.Ctx) (out, error) { return out{}, workflow.ErrTimeout }))
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t)
			fl := workflow.Define("look", body, workflow.Accepts(paid))
			r.worker(r.eng, defs(fl))
			h, err := fl.Start(r.ctx, r.eng, in{}, workflow.WithSignal(paid, 7))
			if err != nil {
				t.Fatal(err)
			}
			got, err := h.Result(r.ctx)
			if name == "wait since reached" { // the signal was there before the wait
				if !errors.Is(err, workflow.ErrTimeout) {
					t.Errorf("with an older signal there: %+v, %v; want ErrTimeout", got, err)
				}
			} else if err != nil || got.N != 7 {
				t.Errorf("with the signal there: %+v, %v; want 7", got, err)
			}
			h, err = fl.Start(r.ctx, r.eng, in{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.Result(r.ctx); !errors.Is(err, workflow.ErrTimeout) {
				t.Errorf("with no signal: %v, want ErrTimeout", err)
			}
		})
	}
}
