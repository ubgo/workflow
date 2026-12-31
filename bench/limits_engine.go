//go:build !v02

package main

import (
	"context"
	"errors"

	"github.com/ubgo/workflow"
)

const flowCapped = "bench-capped" // a plain job under a limit that is reached

func (s *limits) run(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{pool: s.pool, notify: e.system == "postgres"})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	rec := newRecorder(s.runs)
	job := newCapped(s, rec)
	fl := workflow.Define(flowCapped, func(ctx workflow.Ctx, m msg) (int, error) {
		return 0, job.run(ctx, m)
	}).LimitBy(s.limit, func(msg) string { return limitKey })
	f, err := w.startFleet(ctx, s.workers, s.conc, nil, fl)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, f.stop()) }()
	enqueue := starter(fl, f.engs[0])
	return s.measure(ctx, enqueue, rec, job)
}
