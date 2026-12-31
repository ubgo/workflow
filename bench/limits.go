package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// limits runs plain jobs under one key with room for a few at once, on several
// workers that share nothing but the database. Each job counts itself in and
// out; one that finds more than the limit inside is a breach, and the run
// fails.
//
// Short jobs measure the throughput, and may never fill the key: then a
// store that admitted everyone would not be caught. So more jobs follow that
// stay until the key is full, and a while longer. A run whose key was never
// full fails too, since it checked nothing.
type limits struct {
	common
	fleetSize
	runs     int
	limit    int
	hold     time.Duration
	full     int
	fullHold time.Duration
}

func (s *limits) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	s.fleetSize.flags(fs)
	runsFlag(fs, &s.runs)
	fs.IntVar(&s.limit, "limit", 10, "runs of the key at once")
	fs.DurationVar(&s.hold, "hold", 10*time.Millisecond, "how long each job runs")
	fs.IntVar(&s.full, "full", 100, "jobs that follow and fill the key, at least -limit")
	fs.DurationVar(&s.fullHold, "full-hold", 300*time.Millisecond, "how long each of those stays once the key is full")
}

func (s *limits) check(env) error {
	if s.full < s.limit {
		return errors.New("-full must be at least -limit")
	}
	return errors.Join(s.common.check(), s.fleetSize.check(), atLeast(1, "runs", s.runs), atLeast(1, "limit", s.limit))
}

var limitsCols = []string{
	"runs", "limit", "workers", "slots per worker", "job time", "enqueue/s",
	"end-to-end jobs/s", "most at once", "breaches", "duplicates", "load start / end",
}

// inside counts the jobs that run at one moment, over every worker.
type inside struct {
	max            int64
	now, most, bad atomic.Int64
}

// enter counts a job in and returns how it leaves.
func (c *inside) enter() (leave func()) {
	n := c.now.Add(1)
	for {
		m := c.most.Load()
		if n <= m || c.most.CompareAndSwap(m, n) {
			break
		}
	}
	if n > c.max {
		c.bad.Add(1)
	}
	return func() { c.now.Add(-1) }
}

// kindFull is a job of the second phase, which fills the key.
const kindFull = "full"

// capped is the job of the limits scenario.
type capped struct {
	of       *limits
	rec      *recorder
	in       inside
	fullOnce sync.Once
	full     chan struct{} // closed once the limit is reached in the second phase
	stayed   atomic.Int64
}

func newCapped(of *limits, rec *recorder) *capped {
	return &capped{of: of, rec: rec, in: inside{max: int64(of.limit)}, full: make(chan struct{})}
}

func (c *capped) run(ctx context.Context, m msg) error {
	defer c.in.enter()()
	if m.K != kindFull {
		time.Sleep(c.of.hold)
		c.rec.handle(m)
		return nil
	}
	if c.in.now.Load() >= c.in.max {
		c.fullOnce.Do(func() { close(c.full) })
	}
	select {
	case <-c.full:
		time.Sleep(c.of.fullHold)
	case <-time.After(c.of.timeout):
	case <-ctx.Done():
		return ctx.Err()
	}
	c.stayed.Add(1)
	return nil
}

// measure runs both phases.
func (s *limits) measure(ctx context.Context, enqueue enqueueFunc, rec *recorder, job *capped) (res result, err error) {
	l := s.load(enqueue, rec)
	if err := l.warmup(ctx); err != nil {
		return res, err
	}
	l0 := loadAverage()
	tp, err := l.throughput(ctx, s.runs)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	if _, err := l.put(ctx, s.full, kindFull); err != nil {
		return res, fmt.Errorf("jobs that fill the key: %w", err)
	}
	var never error
	for deadline := time.Now().Add(s.timeout); job.stayed.Load() < int64(s.full); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) || ctx.Err() != nil {
			never = fmt.Errorf("%d of %d jobs that fill the key ended", job.stayed.Load(), s.full)
			break
		}
	}
	res = one(
		count(s.runs),
		count(s.limit),
		count(s.workers),
		count(s.conc),
		txt(s.hold.String()),
		num(tp.EnqueuePerS, 0, ""),
		num(tp.E2EPerS, 0, ""),
		num(float64(job.in.most.Load()), 0, ""),
		num(float64(job.in.bad.Load()), 0, ""),
		num(float64(tp.Dups), 0, ""),
		loads(l0),
	)
	if n := job.in.bad.Load(); n > 0 {
		return res, fmt.Errorf("the limit was passed: %d jobs started with %d at once allowed, %d at the most", n, s.limit, job.in.most.Load())
	}
	if most := job.in.most.Load(); most < job.in.max {
		never = errors.Join(never, fmt.Errorf("the key never held more than %d of %d: the limit was not tried", most, job.in.max))
	}
	return res, never
}
