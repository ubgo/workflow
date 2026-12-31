package enginetest_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

type order struct{ ID string }

type receipt struct{ Total int }

var smokeChild = workflow.Define("smoke-child", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Run(ctx, "price", func(context.Context) (receipt, error) { return receipt{Total: 42}, nil })
})

var smokeParent = workflow.Define("smoke-parent", func(ctx workflow.Ctx, in order) (receipt, error) {
	if err := workflow.Sleep(ctx, "nap", 10*time.Millisecond); err != nil {
		return receipt{}, err
	}
	return workflow.Call(ctx, "child", smokeChild, in)
})

// TestEngineSmoke runs a parent that sleeps and calls a child through the
// engine on the SQL backend.
func TestEngineSmoke(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		be := e.Open(t, e.Loc(t)).Backend()
		eng := engine.New(be, engine.Poll(20*time.Millisecond))
		w := eng.Worker()
		if err := w.Register(smokeParent, smokeChild); err != nil {
			t.Fatal(err)
		}
		errc := make(chan error, 1)
		go func() { errc <- w.Start(ctx) }()
		h, err := smokeParent.Start(ctx, eng, order{ID: "o1"})
		if err != nil {
			t.Fatal(err)
		}
		out, err := h.Result(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if out.Total != 42 {
			t.Fatalf("total %d", out.Total)
		}
		if err := w.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	})
}
