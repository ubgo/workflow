//go:build !v02

package main

import (
	"context"
)

// scenarioInsert: p.jobs plain jobs inserted from p.producers goroutines,
// no worker running.
func scenarioInsert(ctx context.Context, p params, pgs *pgServer) (result, error) {
	if p.system == "river" {
		return p.insertRiver(ctx, pgs)
	}
	return p.insertStore(ctx, pgs)
}

func (p params) insertRiver(ctx context.Context, pgs *pgServer) (res result, err error) {
	r, err := openRiver(ctx, pgs)
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, r, &err)
	enqueue, err := r.start(ctx, 0, 0, nil)
	if err != nil {
		return res, err
	}
	return p.measureInsert(ctx, enqueue)
}

func (p params) insertStore(ctx context.Context, pgs *pgServer) (res result, err error) {
	w, err := p.open(ctx, pgs)
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	fl := jobFlow(flowJob, newRecorder(0))
	return p.measureInsert(ctx, starter(fl, w.newEngine(engineStartOnly()...)))
}
