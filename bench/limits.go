package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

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
	p        params
	rec      *recorder
	in       inside
	fullOnce sync.Once
	full     chan struct{} // closed once the limit is reached in the second phase
	stayed   atomic.Int64
}

func newCapped(p params, rec *recorder) *capped {
	return &capped{p: p, rec: rec, in: inside{max: int64(p.limit)}, full: make(chan struct{})}
}

func (c *capped) run(ctx context.Context, m msg) error {
	defer c.in.enter()()
	if m.K != kindFull {
		time.Sleep(c.p.hold)
		c.rec.handle(m)
		return nil
	}
	if c.in.now.Load() >= c.in.max {
		c.fullOnce.Do(func() { close(c.full) })
	}
	select {
	case <-c.full:
		time.Sleep(c.p.fullHold)
	case <-time.After(c.p.timeout):
	case <-ctx.Done():
		return ctx.Err()
	}
	c.stayed.Add(1)
	return nil
}

// measureLimits runs both phases of the limits scenario.
func (p params) measureLimits(ctx context.Context, enqueue enqueueFunc, rec *recorder, job *capped) (res result, err error) {
	if err := warmup(ctx, enqueue, rec, p.warm, p.payload, p.timeout); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := loadAverage()
	tp, err := throughput(ctx, enqueue, rec, p.runs, p.producers, p.payload, p.timeout)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	if _, err := enqueueAll(ctx, enqueue, p.full, p.producers, p.payload, kindFull); err != nil {
		return res, fmt.Errorf("jobs that fill the key: %w", err)
	}
	var never error
	for deadline := time.Now().Add(p.timeout); job.stayed.Load() < int64(p.full); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) || ctx.Err() != nil {
			never = fmt.Errorf("%d of %d jobs that fill the key ended", job.stayed.Load(), p.full)
			break
		}
	}
	res = one(count(p.runs), count(p.limit), count(p.workers), count(p.conc), txt(p.hold.String()), num(tp.EnqueuePerS, 0, ""), num(tp.E2EPerS, 0, ""),
		num(float64(job.in.most.Load()), 0, ""), num(float64(job.in.bad.Load()), 0, ""), num(float64(tp.Dups), 0, ""), loads(l0))
	if n := job.in.bad.Load(); n > 0 {
		return res, fmt.Errorf("the limit was passed: %d jobs started with %d at once allowed, %d at the most", n, p.limit, job.in.most.Load())
	}
	if most := job.in.most.Load(); most < job.in.max {
		never = errors.Join(never, fmt.Errorf("the key never held more than %d of %d: the limit was not tried", most, job.in.max))
	}
	return res, never
}
