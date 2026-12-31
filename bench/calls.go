//go:build !v02

package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// scenarioCalls: p.runs runs of a flow of p.calls saved calls.
func scenarioCalls(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	w, err := p.open(ctx, pgs)
	defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
	if err != nil {
		return res, err
	}
	rec := newRecorder(p.runs)
	fl := callsFlow(rec, p.calls)
	eng := w.newEngine()
	wk, err := startWorker(ctx, eng, p.conc, fl)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, wk.stop()) }()
	if err := warmup(ctx, starter(fl, eng), rec, p.warm, p.payload, p.timeout); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	before, err := w.writes(ctx)
	if err != nil {
		return res, err
	}
	l0 := loadAverage()
	tp, err := throughput(ctx, starter(fl, eng), rec, p.runs, p.producers, p.payload, p.timeout)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	after, err := w.writes(ctx)
	if err != nil {
		return res, err
	}
	calls := float64(p.runs * p.calls)
	records, runs := na(), na()
	if w.engine == "postgres" {
		records = num(float64(after.records-before.records)/calls, 2, "")
		runs = num(float64(after.runs-before.runs)/calls, 2, "")
	}
	return one(count(p.runs), count(p.calls), count(p.conc), num(tp.E2EPerS, 0, ""), num(tp.E2EPerS*float64(p.calls), 0, ""), records, runs,
		num(float64(tp.Dups), 0, ""), loads(l0)), nil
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
	q := "SELECT coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del) FILTER (WHERE relname = $1), 0), coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del) FILTER (WHERE relname = $2), 0) FROM pg_stat_user_tables"
	err := w.db().QueryRowContext(ctx, q, prefix+"records", prefix+"runs").Scan(&tw.records, &tw.runs)
	return tw, err
}
