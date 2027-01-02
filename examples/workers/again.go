package main

import (
	"context"
	"errors"

	"github.com/ubgo/workflow"
)

// snippet:once
// startOnce starts the run of an order, or returns the one that somebody started already.
func startOnce(ctx context.Context, h workflow.Host, order Order) (workflow.Handle[string], error) {
	run, err := Fulfil.Start(ctx, h, order, workflow.Key("order-"+order.ID), workflow.KeepKey())
	switch {
	case errors.Is(err, workflow.ErrKeyConflict): // it matches ErrExists too: that run has another input
		return run, err
	case errors.Is(err, workflow.ErrExists):
		return run, nil
	}
	return run, err
}

// snippet:end
