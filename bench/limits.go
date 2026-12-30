package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
)

const flowCapped = "bench-capped" // a plain job under a limit that is reached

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
	in := &inside{max: int64(p.limit)}
	var (
		fullOnce sync.Once
		full     = make(chan struct{}) // closed once the limit is reached in the second phase
		stayed   atomic.Int64
	)
	fl := workflow.Define(flowCapped, func(ctx workflow.Ctx, m msg) (int, error) {
		defer in.enter()()
		if m.K == kindFull {
			if in.now.Load() >= in.max {
				fullOnce.Do(func() { close(full) })
			}
			select {
			case <-full:
				time.Sleep(p.fullHold)
			case <-time.After(p.timeout):
			case <-ctx.Done():
				return 0, ctx.Err()
			}
			stayed.Add(1)
			return 0, nil
		}
		time.Sleep(p.hold)
		rec.handle(m)
		return 0, nil
	}).LimitBy(p.limit, func(msg) string { return limitKey })
	f, err := w.startFleet(ctx, p.workers, p.conc, nil, fl)
	defer func() { err = errors.Join(err, f.stop()) }()
	if err != nil {
		return res, err
	}
	enqueue := starter(fl, f.engs[0])
	if err := warmup(ctx, enqueue, rec, p.warm, p.payload, p.timeout); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := load()
	tp, err := throughput(ctx, enqueue, rec, p.runs, p.producers, p.payload, p.timeout)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	if _, err := enqueueAll(ctx, enqueue, p.full, p.producers, p.payload, kindFull); err != nil {
		return res, fmt.Errorf("jobs that fill the key: %w", err)
	}
	var never error
	for deadline := time.Now().Add(p.timeout); stayed.Load() < int64(p.full); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) || ctx.Err() != nil {
			never = fmt.Errorf("%d of %d jobs that fill the key ended", stayed.Load(), p.full)
			break
		}
	}
	res = one(count(p.runs), count(p.limit), count(p.workers), count(p.conc), txt(p.hold.String()), num(tp.EnqueuePerS, 0, ""), num(tp.E2EPerS, 0, ""),
		num(float64(in.most.Load()), 0, ""), num(float64(in.bad.Load()), 0, ""), num(float64(tp.Dups), 0, ""), loads(l0))
	if n := in.bad.Load(); n > 0 {
		return res, fmt.Errorf("the limit was passed: %d jobs started with %d at once allowed, %d at the most", n, p.limit, in.most.Load())
	}
	if most := in.most.Load(); most < in.max {
		never = errors.Join(never, fmt.Errorf("the key never held more than %d of %d: the limit was not tried", most, in.max))
	}
	return res, never
}
