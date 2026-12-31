//go:build !v02

package main

import (
	"context"
)

func (s *insert) run(ctx context.Context, e env) (result, error) {
	if e.system == "river" {
		return s.onRiver(ctx, e)
	}
	return s.onStore(ctx, e)
}

func (s *insert) onRiver(ctx context.Context, e env) (res result, err error) {
	r, err := openRiver(ctx, e.pg)
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, r, &err)
	enqueue, err := r.start(ctx, 0, 0, nil)
	if err != nil {
		return res, err
	}
	return s.measure(ctx, enqueue)
}

func (s *insert) onStore(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	fl := jobFlow(flowJob, newRecorder(0))
	return s.measure(ctx, starter(fl, w.newEngine(engineStartOnly()...)))
}
