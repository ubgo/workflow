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
func scenarioE2E(ctx context.Context, p params, pgs *pgServer) (result, error) {
	if p.system == "river" {
		return p.e2eRiver(ctx, pgs)
	}
	return p.e2eStore(ctx, pgs)
}

func (p params) e2eRiver(ctx context.Context, pgs *pgServer) (res result, err error) {
	r, err := openRiver(ctx, pgs)
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, r, &err)
	var seeded time.Duration
	if p.backlog > 0 {
		if seeded, err = r.seedBacklog(ctx, p.backlog, p.payload); err != nil {
			return res, fmt.Errorf("backlog: %w", err)
		}
	}
	rec := newRecorder(p.jobs)
	enqueue, err := r.start(ctx, p.conc, p.fetch, rec)
	if err != nil {
		return res, err
	}
	left := func() (string, error) {
		var n int
		err := r.pool.QueryRow(ctx, "SELECT count(*) FROM river_job WHERE queue = 'backlog' AND state = 'available'").Scan(&n)
		return fmt.Sprint(n), err
	}
	return p.measureE2E(ctx, pgs, enqueue, rec, seeded, left)
}

func (p params) e2eStore(ctx context.Context, pgs *pgServer) (res result, err error) {
	w, err := p.open(ctx, pgs)
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	rec := newRecorder(p.jobs)
	var seeded time.Duration
	if p.backlog > 0 {
		if seeded, err = w.seedClones(ctx, jobFlow(flowBacklog, rec), p.backlog, p.payload); err != nil {
			return res, fmt.Errorf("backlog: %w", err)
		}
	}
	eng := w.newEngine()
	fl := jobFlow(flowJob, rec)
	wk, err := startWorker(ctx, eng, p.conc, fl)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, wk.stop()) }()
	left := func() (string, error) {
		q := "SELECT count(*) FROM " + prefix + "runs WHERE flow = " + w.mark(1) + " AND status = 'queued'"
		n, err := w.count(ctx, q, flowBacklog)
		return fmt.Sprint(n), err
	}
	return p.measureE2E(ctx, pgs, starter(fl, eng), rec, seeded, left)
}
