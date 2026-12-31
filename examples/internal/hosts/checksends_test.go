package hosts_test

import (
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// A web server that has only a Ref asks its own process's connection what the
// workers of another one accept.
func TestCheckSends(t *testing.T) {
	eachEngine(t, func(t *testing.T, h *engines) {
		web := engine.New(h.open(t), engine.Clock(h.clk), engine.StartOnly(), engine.Logger(nil))
		stop := workflow.NewSignal[string]("stop")
		sendsOK := workflow.Ref[string, string]("sends", workflow.Accepts(ok))
		sendsStop := workflow.Ref[string, string]("sends", workflow.Accepts(stop))
		if err := web.CheckSends(t.Context(), sendsOK, sendsStop); err != nil {
			t.Fatalf("no worker yet: %v", err)
		}
		eng := h.engine(t)
		defer h.work(t, eng, []workflow.Definition{define("sends", func(ctx workflow.Ctx, _ string) (string, error) { return wait(ctx) })})()
		if err := eng.Idle(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := web.CheckSends(t.Context(), sendsOK); err != nil {
			t.Errorf("the worker accepts it: %v", err)
		}
		if err := web.CheckSends(t.Context(), sendsOK, sendsStop); !errors.Is(err, workflow.ErrUnknownSignal) {
			t.Errorf("no worker accepts it: %v, want ErrUnknownSignal", err)
		}
	})
}
