package engine_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
)

func (c *keyedCard) keys() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.charges)
}

// keyedCard is a provider that dedupes by key.
type keyedCard struct {
	mu      sync.Mutex
	charges map[string]int
}

func (c *keyedCard) Name() string { return "card.charge" }

func (c *keyedCard) Keyed() bool { return true }

func (c *keyedCard) Run(ctx context.Context, v in) (out, error) {
	k, _ := workflow.CallKey(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.charges[k]++
	return out{N: 100}, nil
}

type keyedFn struct {
	name string
	fn   func(ctx context.Context, v in) (out, error)
}

func (k keyedFn) Name() string { return k.name }

func (k keyedFn) Keyed() bool { return true }

func (k keyedFn) Run(ctx context.Context, v in) (out, error) { return k.fn(ctx, v) }

func ro(ctx workflow.Ctx, id string, fn func() error) error {
	_, err := workflow.Run(ctx, id, func(context.Context) (out, error) { return out{}, fn() }, workflow.ReadOnly())
	return err
}

// errLostReply is a provider that may have acted or not.
var errLostReply = errors.New("the reply was lost")

// errC fails a run for good.
var errC = workflow.Permanent(errors.New("no courier"))

func defs(ds ...workflow.Definition) []workflow.Definition { return ds }

type in struct{ ID string }

type out struct{ N int }

var everyMinute = cron.Spec{Expr: "* * * * *"}

var hourly = cron.Spec{Expr: "0 * * * *"}

// tickFlow is a flow whose body only saves one call.
func tickFlow(name string, opts ...workflow.DefineOption) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "work", func(context.Context) (out, error) { return out{N: 1}, nil })
	}, opts...)
}

type order struct{ ID string }

type receipt struct{ Total int }

// plain is a flow with one call that counts its runs.
func plain(name string, n *atomic.Int32) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "one", func(context.Context) (out, error) {
			return out{N: int(n.Add(1))}, nil
		})
	})
}
