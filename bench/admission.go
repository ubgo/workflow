//go:build !v02

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"sync/atomic"
	"time"
)

// admission is what a limit costs beside many active runs: those park on a
// signal while they hold a slot of one limit key, then plain jobs under the
// same key run end to end. Each job is admitted (the key's count read and
// raised) and settled (the count lowered).
type admission struct {
	common
	jobs   int
	active int
}

func (s *admission) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	jobsFlag(fs, &s.jobs)
	fs.IntVar(&s.active, "active", 0, "runs parked holding a slot of the limit key")
}

func (s *admission) check(env) error {
	return errors.Join(s.common.check(), atLeast(1, "jobs", s.jobs), atLeast(0, "active", s.active))
}

var admissionCols = []string{
	"active runs", "jobs", "workers", "enqueue/s", "end-to-end jobs/s",
	"slots held at start", "duplicates", "setup time", "load start / end",
}

func (s *admission) run(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	rec := newRecorder(s.jobs)
	var entered atomic.Int64
	hold := holdFlow(func() { entered.Add(1) })
	lim := limitedFlow(rec)
	eng := w.newEngine()
	wk, err := startWorker(ctx, eng, s.conc, hold, lim)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, wk.stop()) }()
	var setup time.Duration
	if s.active > 0 {
		t := time.Now()
		if _, err := s.load(starter(hold, eng), nil).put(ctx, s.active, kindWarm); err != nil {
			return res, fmt.Errorf("active runs: %w", err)
		}
		if err := w.waitParked(ctx, flowHold, s.active, s.timeout); err != nil {
			return res, err
		}
		setup = time.Since(t)
		if err := w.analyze(ctx); err != nil {
			return res, err
		}
	}
	l := s.load(starter(lim, eng), rec)
	if err := l.warmup(ctx); err != nil {
		return res, err
	}
	held, _, err := w.store.Backend().Holding(ctx, limitKey)
	if err != nil {
		return res, err
	}
	l0 := loadAverage()
	tp, err := l.throughput(ctx, s.jobs)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	return one(
		count(s.active),
		count(s.jobs),
		count(s.conc),
		num(tp.EnqueuePerS, 0, ""),
		num(tp.E2EPerS, 0, ""),
		count(held),
		num(float64(tp.Dups), 0, ""),
		secs(setup),
		loads(l0),
	), nil
}
