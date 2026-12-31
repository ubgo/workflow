//go:build !v02

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"time"
)

// calls times runs of a flow that saves several calls.
type calls struct {
	common
	runs  int
	calls int
}

func (s *calls) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	runsFlag(fs, &s.runs)
	callsFlag(fs, &s.calls)
}

func (s *calls) check(env) error {
	return errors.Join(s.common.check(), atLeast(1, "runs", s.runs), atLeast(0, "calls", s.calls))
}

var callsCols = []string{
	"runs", "calls per run", "workers", "runs/s", "calls/s", "record rows written per call",
	"run rows written per call", "duplicates", "load start / end",
}

func (s *calls) run(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	rec := newRecorder(s.runs)
	fl := callsFlow(rec, s.calls)
	eng := w.newEngine()
	wk, err := startWorker(ctx, eng, s.conc, fl)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, wk.stop()) }()
	l := s.load(starter(fl, eng), rec)
	if err := l.warmup(ctx); err != nil {
		return res, err
	}
	before, err := w.writes(ctx)
	if err != nil {
		return res, err
	}
	l0 := loadAverage()
	tp, err := l.throughput(ctx, s.runs)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	after, err := w.writes(ctx)
	if err != nil {
		return res, err
	}
	saved := float64(s.runs * s.calls)
	records, runs := na(), na()
	if w.engine == "postgres" {
		records = num(float64(after.records-before.records)/saved, 2, "")
		runs = num(float64(after.runs-before.runs)/saved, 2, "")
	}
	return one(
		count(s.runs),
		count(s.calls),
		count(s.conc),
		num(tp.E2EPerS, 0, ""),
		num(tp.E2EPerS*float64(s.calls), 0, ""),
		records,
		runs,
		num(float64(tp.Dups), 0, ""),
		loads(l0),
	), nil
}

// tableWrites are row writes (inserts, updates, deletes) per table.
type tableWrites struct{ records, runs int64 }

// writes reads Postgres's row-write counters of the records and runs
// tables, after waiting for the backends to flush their counts.
func (w *wfStore) writes(ctx context.Context) (tableWrites, error) {
	var tw tableWrites
	if w.engine != "postgres" {
		return tw, nil
	}
	time.Sleep(3 * time.Second)
	q := "SELECT coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del) FILTER (WHERE relname = $1), 0)," +
		" coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del) FILTER (WHERE relname = $2), 0) FROM pg_stat_user_tables"
	err := w.db().QueryRowContext(ctx, q, prefix+"records", prefix+"runs").Scan(&tw.records, &tw.runs)
	return tw, err
}
