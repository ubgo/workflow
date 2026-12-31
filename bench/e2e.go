package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// dbCPU is the CPU time the Postgres server has used so far, an error on
// SQLite, which runs inside this process.
func (p params) dbCPU(ctx context.Context, pgs *pgServer) (time.Duration, error) {
	if p.system == "sqlite" {
		return 0, errors.New("no database server")
	}
	return pgs.cpu(ctx)
}

// measureE2E is the warm-up, the timed jobs and the pickup probes of a
// system whose worker runs; check reads the backlog left.
func (p params) measureE2E(ctx context.Context, pgs *pgServer, enqueue enqueueFunc, rec *recorder, seeded time.Duration, check func() (string, error)) (res result, err error) {
	if err := warmup(ctx, enqueue, rec, p.warm, p.payload, p.timeout); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := loadAverage()
	cpu0, dbErr := p.dbCPU(ctx, pgs)
	tp, err := throughput(ctx, enqueue, rec, p.jobs, p.producers, p.payload, p.timeout)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	dbCPU, cpuErr := p.dbCPU(ctx, pgs)
	dbErr = errors.Join(dbErr, cpuErr)
	dbCPU -= cpu0
	lat, err := latency(ctx, enqueue, rec, p.probes, p.payload, p.gap, p.span, p.timeout)
	if err != nil {
		return res, fmt.Errorf("latency: %w", err)
	}
	left, cerr := check()
	if n := rec.bad.Load(); n > 0 {
		return res, fmt.Errorf("%d jobs had an unknown phase", n)
	}
	perJob, busy := na(), na()
	if dbErr == nil {
		perJob = micros(dbCPU / time.Duration(p.jobs))
		busy = num(dbCPU.Seconds()/tp.Took.Seconds(), 2, "")
	}
	return one(count(p.backlog), count(p.jobs), count(p.producers), count(p.conc), num(tp.EnqueuePerS, 0, ""), num(tp.E2EPerS, 0, ""),
		dur(lat.P50), dur(lat.P95), dur(lat.P99), dur(lat.Max), perJob, busy, num(float64(tp.Dups), 0, ""), txt(left), secs(seeded), loads(l0)), cerr
}
