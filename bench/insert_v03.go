//go:build !v02

package main

import (
	"context"
	"errors"
)

// scenarioInsert: p.jobs plain jobs inserted from p.producers goroutines,
// no worker running.
func scenarioInsert(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	rec := newRecorder(0)
	var enqueue enqueueFunc
	if p.system == "river" {
		var r *riverSys
		r, err = openRiver(ctx, pgs)
		defer func() { err = errors.Join(err, closeIf(ctx, r)) }()
		if err != nil {
			return res, err
		}
		if enqueue, err = r.start(ctx, 0, 0, nil); err != nil {
			return res, err
		}
	} else {
		var w *wfStore
		w, err = p.open(ctx, pgs)
		defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
		if err != nil {
			return res, err
		}
		enqueue = starter(jobFlow(flowJob, rec), w.newEngine(engineStartOnly()...))
	}
	return p.measureInsert(ctx, enqueue)
}
