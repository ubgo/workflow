//go:build !v02

package main

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// scenarioAdmission (C4): p.active runs park on a signal while holding a
// slot of one limit key, then p.jobs plain jobs under the same key run end
// to end: each is admitted (the key's count read and raised) and settled
// (the count lowered).
func scenarioAdmission(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	w, err := p.open(ctx, pgs)
	defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
	if err != nil {
		return res, err
	}
	rec := newRecorder(p.jobs)
	var entered atomic.Int64
	hold := holdFlow(func() { entered.Add(1) })
	lim := limitedFlow(rec)
	eng := w.newEngine()
	wk, err := startWorker(ctx, eng, p.conc, hold, lim)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, wk.stop()) }()
	var setup time.Duration
	if p.active > 0 {
		t := time.Now()
		if _, err := enqueueAll(ctx, starter(hold, eng), p.active, p.producers, p.payload, kindWarm); err != nil {
			return res, fmt.Errorf("active runs: %w", err)
		}
		if err := w.waitParked(ctx, flowHold, p.active, p.timeout); err != nil {
			return res, err
		}
		setup = time.Since(t)
		if err := w.analyze(ctx); err != nil {
			return res, err
		}
	}
	if err := warmup(ctx, starter(lim, eng), rec, p.warm, p.payload, p.timeout); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	held, _, err := w.store.Backend().Holding(ctx, limitKey)
	if err != nil {
		return res, err
	}
	l0 := loadAverage()
	tp, err := throughput(ctx, starter(lim, eng), rec, p.jobs, p.producers, p.payload, p.timeout)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	return one(count(p.active), count(p.jobs), count(p.conc), num(tp.EnqueuePerS, 0, ""), num(tp.E2EPerS, 0, ""), count(held),
		num(float64(tp.Dups), 0, ""), secs(setup), loads(l0)), nil
}
