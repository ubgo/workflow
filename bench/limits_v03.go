//go:build !v02

package main

import (
	"context"
	"errors"

	"github.com/ubgo/workflow"
)

const flowCapped = "bench-capped" // a plain job under a limit that is reached

// scenarioLimits: p.runs plain jobs under one key with room for p.limit,
// taken by p.workers workers that share nothing but the database. Each job
// counts itself in and out; one that finds more than the limit inside is a
// breach, and the run fails.
//
// Short jobs measure the throughput, and may never fill the key: then a
// store that admitted everyone would not be caught. So p.full more jobs
// follow that stay until the key is full, and p.fullHold longer. A run whose
// key was never full fails too, since it checked nothing.
func scenarioLimits(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	w, err := openStore(ctx, p.system, pgs, storeOpts{sqliteDir: p.sqliteDir, pool: p.pool, notify: p.system == "postgres"})
	defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
	if err != nil {
		return res, err
	}
	rec := newRecorder(p.runs)
	job := newCapped(p, rec)
	fl := workflow.Define(flowCapped, func(ctx workflow.Ctx, m msg) (int, error) {
		return 0, job.run(ctx, m)
	}).LimitBy(p.limit, func(msg) string { return limitKey })
	f, err := w.startFleet(ctx, p.workers, p.conc, nil, fl)
	defer func() { err = errors.Join(err, f.stop()) }()
	if err != nil {
		return res, err
	}
	enqueue := starter(fl, f.engs[0])
	return p.measureLimits(ctx, enqueue, rec, job)
}
