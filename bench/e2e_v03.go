//go:build !v02

package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// scenarioE2E: a backlog of p.backlog ready rows no measured worker takes,
// then warm-up, p.jobs plain jobs enqueued while p.conc worker slots run
// them, then sequential pickup-latency probes.
func scenarioE2E(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	rec := newRecorder(p.jobs)
	var (
		enqueue enqueueFunc
		seeded  time.Duration
		check   func() (string, error)
	)
	if p.system == "river" {
		var r *riverSys
		r, err = openRiver(ctx, pgs)
		defer func() { err = errors.Join(err, closeIf(ctx, r)) }()
		if err != nil {
			return res, err
		}
		if p.backlog > 0 {
			if seeded, err = r.seedBacklog(ctx, p.backlog, p.payload); err != nil {
				return res, fmt.Errorf("backlog: %w", err)
			}
		}
		if enqueue, err = r.start(ctx, p.conc, p.fetch, rec); err != nil {
			return res, err
		}
		check = func() (string, error) {
			var n int
			err := r.pool.QueryRow(ctx, "SELECT count(*) FROM river_job WHERE queue = 'backlog' AND state = 'available'").Scan(&n)
			return fmt.Sprint(n), err
		}
	} else {
		var w *wfStore
		w, err = p.open(ctx, pgs)
		defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
		if err != nil {
			return res, err
		}
		if p.backlog > 0 {
			if seeded, err = w.seedClones(ctx, jobFlow(flowBacklog, rec), p.backlog, p.payload); err != nil {
				return res, fmt.Errorf("backlog: %w", err)
			}
		}
		eng := w.newEngine()
		fl := jobFlow(flowJob, rec)
		var wk *worker
		wk, err = startWorker(ctx, eng, p.conc, fl)
		if err != nil {
			return res, err
		}
		defer func() { err = errors.Join(err, wk.stop()) }()
		enqueue = starter(fl, eng)
		check = func() (string, error) {
			n, err := w.count(ctx, "SELECT count(*) FROM "+prefix+"runs WHERE flow = "+w.mark(1)+" AND status = 'queued'", flowBacklog)
			return fmt.Sprint(n), err
		}
	}
	return p.measureE2E(ctx, pgs, enqueue, rec, seeded, check)
}
