package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

type order struct{ ID string }
type receipt struct{ Total int }

var child = workflow.Define("smoke-child", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Run(ctx, "price", func(context.Context) (receipt, error) { return receipt{Total: 42}, nil })
})

var parent = workflow.Define("smoke-parent", func(ctx workflow.Ctx, in order) (receipt, error) {
	if err := workflow.Sleep(ctx, "nap", 10*time.Millisecond); err != nil {
		return receipt{}, err
	}
	return workflow.Call(ctx, "child", child, in)
})

func TestSmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	be := memory.New()
	eng := engine.New(be, engine.Poll(20*time.Millisecond))
	w := eng.Worker()
	if err := w.Register(parent, child); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	h, err := parent.Start(ctx, eng, order{ID: "o1"})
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
	if err := stopped(t, errc); err != nil {
		t.Fatal(err)
	}
}
