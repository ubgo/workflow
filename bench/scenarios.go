package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow/engine"
)

func (p params) open(ctx context.Context, pgs *pgServer) (*wfStore, error) {
	return openStore(ctx, p.system, pgs, storeOpts{sqliteDir: p.sqliteDir})
}

// dbCPU is the CPU time the Postgres server has used so far, an error on
// SQLite, which runs inside this process.
func (p params) dbCPU(ctx context.Context, pgs *pgServer) (time.Duration, error) {
	if p.system == "sqlite" {
		return 0, errors.New("no database server")
	}
	return pgs.cpu(ctx)
}

// scenarioInsert: p.jobs plain jobs inserted from p.producers goroutines,
// no worker running.
func scenarioInsert(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	rec := newRecorder(0)
	var enqueue enqueueFunc
	if p.system == "river" {
		var r *riverSys
		r, err = openRiver(ctx, pgs)
		defer func() { err = errors.Join(err, closeIf(ctx, r)) }()
		if err != nil {
			return res, err
		}
		if enqueue, err = r.start(ctx, 0, 0, nil); err != nil {
			return res, err
		}
	} else {
		var w *wfStore
		w, err = p.open(ctx, pgs)
		defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
		if err != nil {
			return res, err
		}
		enqueue = starter(jobFlow(flowJob, rec), w.newEngine(engineStartOnly()...))
	}
	if _, err := enqueueAll(ctx, enqueue, p.warm, p.producers, p.payload, kindWarm); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := load()
	d, err := enqueueAll(ctx, enqueue, p.jobs, p.producers, p.payload, kindTput)
	if err != nil {
		return res, err
	}
	return one(count(p.jobs), count(p.producers), secs(d), num(float64(p.jobs)/d.Seconds(), 0, ""), loads(l0)), nil
}

// scenarioE2E: a backlog of p.backlog ready rows no measured worker takes,
// then warm-up, p.jobs plain jobs enqueued while p.conc worker slots run
// them, then sequential pickup-latency probes.
func scenarioE2E(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	rec := newRecorder(p.jobs)
	var (
		enqueue enqueueFunc
		seeded  time.Duration
		check   func() (string, error)
	)
	if p.system == "river" {
		var r *riverSys
		r, err = openRiver(ctx, pgs)
		defer func() { err = errors.Join(err, closeIf(ctx, r)) }()
		if err != nil {
			return res, err
		}
		if p.backlog > 0 {
			if seeded, err = r.seedBacklog(ctx, p.backlog, p.payload); err != nil {
				return res, fmt.Errorf("backlog: %w", err)
			}
		}
		if enqueue, err = r.start(ctx, p.conc, p.fetch, rec); err != nil {
			return res, err
		}
		check = func() (string, error) {
			var n int
			err := r.pool.QueryRow(ctx, "SELECT count(*) FROM river_job WHERE queue = 'backlog' AND state = 'available'").Scan(&n)
			return fmt.Sprint(n), err
		}
	} else {
		var w *wfStore
		w, err = p.open(ctx, pgs)
		defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
		if err != nil {
			return res, err
		}
		if p.backlog > 0 {
			if seeded, err = w.seedClones(ctx, jobFlow(flowBacklog, rec), p.backlog, p.payload); err != nil {
				return res, fmt.Errorf("backlog: %w", err)
			}
		}
		eng := w.newEngine()
		fl := jobFlow(flowJob, rec)
		var wk *worker
		wk, err = startWorker(ctx, eng, p.conc, fl)
		if err != nil {
			return res, err
		}
		defer func() { err = errors.Join(err, wk.stop()) }()
		enqueue = starter(fl, eng)
		check = func() (string, error) {
			n, err := w.count(ctx, "SELECT count(*) FROM "+prefix+"runs WHERE flow = "+w.mark(1)+" AND status = 'queued'", flowBacklog)
			return fmt.Sprint(n), err
		}
	}
	if err := warmup(ctx, enqueue, rec, p.warm, p.payload, p.timeout); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := load()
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

// scenarioClaim (C5): the cost of one Claim of p.batch runs with p.backlog
// ready rows in the table, timed claim by claim on the backend directly.
func scenarioClaim(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	w, err := p.open(ctx, pgs)
	defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
	if err != nil {
		return res, err
	}
	rec := newRecorder(0)
	fl := jobFlow(flowJob, rec)
	const warmClaims = 5
	ready := (p.claims + warmClaims) * p.batch
	var seeded time.Duration
	if p.backlog > 0 {
		src := jobFlow(flowBacklog, rec)
		if p.kind == "same" {
			src = fl
		}
		if seeded, err = w.seedClones(ctx, src, p.backlog, p.payload); err != nil {
			return res, fmt.Errorf("backlog: %w", err)
		}
	}
	if p.kind != "same" || p.backlog < ready {
		if _, err := enqueueAll(ctx, starter(fl, w.newEngine(engineStartOnly()...)), ready, p.producers, p.payload, kindTput); err != nil {
			return res, fmt.Errorf("ready runs: %w", err)
		}
	}
	if err := w.analyze(ctx); err != nil {
		return res, err
	}
	be := w.store.Backend()
	req := engine.ClaimRequest{Node: "bench", Flows: map[string]engine.ServedFlow{flowJob: {Versions: []engine.ServedVersion{{Version: 1}}}},
		Max: p.batch, Lease: time.Hour, LiveWithin: time.Minute}
	for range warmClaims {
		if _, _, err := be.Claim(ctx, req); err != nil {
			return res, err
		}
	}
	l0 := load()
	var (
		took    []time.Duration
		claimed int
	)
	for range p.claims {
		t := time.Now()
		c, _, err := be.Claim(ctx, req)
		if err != nil {
			return res, err
		}
		took = append(took, time.Since(t))
		claimed += len(c)
	}
	slices.Sort(took)
	var sum time.Duration
	for _, d := range took {
		sum += d
	}
	mean := sum / time.Duration(len(took))
	kind := p.kind
	if p.backlog == 0 {
		kind = "-"
	}
	res = one(txt(kind), count(p.backlog), count(p.claims), count(p.batch), dur(mean), dur(percentile(took, 50)), dur(percentile(took, 99)),
		num(float64(claimed)/float64(p.claims), 1, ""), secs(seeded), loads(l0))
	if w.engine == "postgres" {
		plan, err := w.explainClaim(ctx)
		if err != nil {
			return res, err
		}
		res.notes = append(res.notes, fmt.Sprintf("claim plan (%s backlog %d):\n```\n%s\n```", kind, p.backlog, plan))
	}
	return res, nil
}

// explainClaim is the plan of the claim's read of one part of its index
// (claim.go, candidates: one queue, needs value, flow, rank and pin), for
// bench-job version 1 in the default queue, in a transaction rolled back.
func (w *wfStore) explainClaim(ctx context.Context) (string, error) {
	tx, err := w.db().BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()
	q := "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) SELECT id, claim_at FROM " + prefix + "runs WHERE queue = '' AND needs = '' AND flow = $2 AND rank = 0 AND pin = $3 AND claim_at <= $1 ORDER BY claim_at, id LIMIT $4 FOR UPDATE SKIP LOCKED"
	rows, err := tx.QueryContext(ctx, q, time.Now().UnixNano(), flowJob, 1, 18)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return "", err
		}
		lines = append(lines, s)
	}
	return strings.Join(lines, "\n"), rows.Err()
}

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
	l0 := load()
	tp, err := throughput(ctx, starter(lim, eng), rec, p.jobs, p.producers, p.payload, p.timeout)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	return one(count(p.active), count(p.jobs), count(p.conc), num(tp.EnqueuePerS, 0, ""), num(tp.E2EPerS, 0, ""), count(held),
		num(float64(tp.Dups), 0, ""), secs(setup), loads(l0)), nil
}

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
	l0 := load()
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

type closer interface{ close(context.Context) error }

// closeIf closes c when it was opened far enough to need it.
func closeIf[C closer](ctx context.Context, c C) error {
	var zero C
	if any(c) == any(zero) {
		return nil
	}
	return c.close(context.WithoutCancel(ctx))
}
