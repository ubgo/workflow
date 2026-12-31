//go:build !v02

package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

func (s *e2e) run(ctx context.Context, e env) (result, error) {
	if e.system == "river" {
		return s.onRiver(ctx, e)
	}
	return s.onStore(ctx, e)
}

func (s *e2e) onRiver(ctx context.Context, e env) (res result, err error) {
	r, err := openRiver(ctx, e.pg)
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, r, &err)
	var seeded time.Duration
	if s.backlog > 0 {
		if seeded, err = r.seedBacklog(ctx, s.backlog, s.payload); err != nil {
			return res, fmt.Errorf("backlog: %w", err)
		}
	}
	rec := newRecorder(s.jobs)
	enqueue, err := r.start(ctx, s.conc, e.riverFetch, rec)
	if err != nil {
		return res, err
	}
	left := func() (string, error) {
		var n int
		err := r.pool.QueryRow(ctx, "SELECT count(*) FROM river_job WHERE queue = 'backlog' AND state = 'available'").Scan(&n)
		return fmt.Sprint(n), err
	}
	return s.measure(ctx, e, enqueue, rec, seeded, left)
}

func (s *e2e) onStore(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	rec := newRecorder(s.jobs)
	var seeded time.Duration
	if s.backlog > 0 {
		if seeded, err = w.seedClones(ctx, jobFlow(flowBacklog, rec), s.backlog, s.payload); err != nil {
			return res, fmt.Errorf("backlog: %w", err)
		}
	}
	eng := w.newEngine()
	fl := jobFlow(flowJob, rec)
	wk, err := startWorker(ctx, eng, s.conc, fl)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, wk.stop()) }()
	left := func() (string, error) {
		q := "SELECT count(*) FROM " + prefix + "runs WHERE flow = " + w.mark(1) + " AND status = 'queued'"
		n, err := w.count(ctx, q, flowBacklog)
		return fmt.Sprint(n), err
	}
	return s.measure(ctx, e, starter(fl, eng), rec, seeded, left)
}
