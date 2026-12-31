package main

import "context"

// This file is what the scenarios of both programs share: the benchmark of
// this tree, and with the build tag v02 the one of the last v0.2 release
// (v02.go). What is timed, and how, is written here once.

type closer interface{ close(context.Context) error }

// closeIf closes c when it was opened far enough to need it.
func closeIf[C closer](ctx context.Context, c C) error {
	var zero C
	if any(c) == any(zero) {
		return nil
	}
	return c.close(context.WithoutCancel(ctx))
}

// scenario is one benchmark: the columns of its table and the function that
// runs it once. A run creates its storage and removes it when it ends, pass
// or fail.
type scenario struct {
	cols []string // after "scenario" and "system"
	run  runFunc
	// noRiver says what River lacks that the scenario measures, "" when
	// River is measured too. On River the row then reads n/a.
	noRiver string
}

type runFunc func(context.Context, params, *pgServer) (result, error)
