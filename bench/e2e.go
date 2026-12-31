package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"time"
)

// e2e times plain jobs from their start to their body, beside a backlog of
// ready rows no measured worker takes: a warm-up, the jobs enqueued while the
// worker runs them, then one probe at a time for the pickup latency.
type e2e struct {
	common
	jobs    int
	backlog int
	probes  int
	gap     time.Duration
	span    time.Duration
}

func (s *e2e) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	jobsFlag(fs, &s.jobs)
	backlogFlag(fs, &s.backlog)
	fs.IntVar(&s.probes, "probes", 100, "sequential pickup-latency probes")
	fs.DurationVar(&s.gap, "gap", 10*time.Millisecond, "shortest idle pause before a probe")
	fs.DurationVar(&s.span, "span", time.Second, "probe pauses spread over [gap, gap+span)")
}

func (s *e2e) check(env) error {
	return errors.Join(s.common.check(), atLeast(1, "jobs", s.jobs), atLeast(0, "backlog", s.backlog), atLeast(1, "probes", s.probes))
}

var e2eCols = []string{
	"backlog", "jobs", "producers", "workers", "enqueue/s", "end-to-end jobs/s",
	"pickup p50", "p95", "p99", "max", "database CPU per job", "database CPUs busy",
	"duplicates", "backlog left", "seed time", "load start / end",
}

// dbCPU is the CPU time the Postgres server has used so far, an error on
// SQLite, which runs inside this process.
func (e env) dbCPU(ctx context.Context) (time.Duration, error) {
	if e.system == "sqlite" {
		return 0, errors.New("no database server")
	}
	return e.pg.cpu(ctx)
}

// measure is the warm-up, the timed jobs and the pickup probes of a
// system whose worker runs; left reads the backlog that is left.
func (s *e2e) measure(
	ctx context.Context, e env, enqueue enqueueFunc, rec *recorder, seeded time.Duration, left func() (string, error),
) (res result, err error) {
	l := s.load(enqueue, rec)
	if err := l.warmup(ctx); err != nil {
		return res, err
	}
	l0 := loadAverage()
	cpu0, dbErr := e.dbCPU(ctx)
	tp, err := l.throughput(ctx, s.jobs)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	dbCPU, cpuErr := e.dbCPU(ctx)
	dbErr = errors.Join(dbErr, cpuErr)
	dbCPU -= cpu0
	lat, err := l.latency(ctx, s.probes, s.gap, s.span)
	if err != nil {
		return res, fmt.Errorf("latency: %w", err)
	}
	backlog, leftErr := left()
	if n := rec.bad.Load(); n > 0 {
		return res, fmt.Errorf("%d jobs had an unknown phase", n)
	}
	perJob, busy := na(), na()
	if dbErr == nil {
		perJob = micros(dbCPU / time.Duration(s.jobs))
		busy = num(dbCPU.Seconds()/tp.Took.Seconds(), 2, "")
	}
	return one(
		count(s.backlog),
		count(s.jobs),
		count(s.producers),
		count(s.conc),
		num(tp.EnqueuePerS, 0, ""),
		num(tp.E2EPerS, 0, ""),
		dur(lat.P50),
		dur(lat.P95),
		dur(lat.P99),
		dur(lat.Max),
		perJob,
		busy,
		num(float64(tp.Dups), 0, ""),
		txt(backlog),
		secs(seeded),
		loads(l0),
	), leftErr
}
