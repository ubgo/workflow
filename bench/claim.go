//go:build !v02

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
)

// claim is the cost of one Claim of batch runs with a backlog of ready rows in
// the table, timed claim by claim on the backend directly.
type claim struct {
	common
	backlog int
	kind    string // of the backlog: other or same
	claims  int
	batch   int
}

func (s *claim) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	backlogFlag(fs, &s.backlog)
	fs.StringVar(&s.kind, "kind", "other", "the backlog is other (a flow no worker serves) or same (the claimed flow)")
	fs.IntVar(&s.claims, "claims", 200, "timed claims")
	fs.IntVar(&s.batch, "batch", 10, "runs per claim")
}

func (s *claim) check(env) error {
	if s.kind != "other" && s.kind != "same" {
		return fmt.Errorf("unknown -kind %q", s.kind)
	}
	return errors.Join(s.common.check(), atLeast(0, "backlog", s.backlog), atLeast(1, "claims", s.claims), atLeast(1, "batch", s.batch))
}

var claimCols = []string{
	"backlog kind", "backlog rows", "claims", "runs per claim", "mean", "p50", "p99",
	"rows per claim", "seed time", "load start / end",
}

func (s *claim) run(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	seeded, err := s.fill(ctx, w)
	if err != nil {
		return res, err
	}
	req := backend.ClaimRequest{
		Node: "bench",
		Flows: map[string]backend.ServedFlow{
			flowJob: {Versions: []backend.ServedVersion{{Version: 1}}},
		},
		Max:        s.batch,
		Lease:      time.Hour,
		LiveWithin: time.Minute,
	}
	be := w.store.Backend()
	for range warmClaims {
		if _, _, err := be.Claim(ctx, req); err != nil {
			return res, err
		}
	}
	l0 := loadAverage()
	took, claimed, err := s.timeClaims(ctx, be, req)
	if err != nil {
		return res, err
	}
	kind := s.kind
	if s.backlog == 0 {
		kind = "-"
	}
	res = one(
		txt(kind),
		count(s.backlog),
		count(s.claims),
		count(s.batch),
		dur(mean(took)),
		dur(percentile(took, 50)),
		dur(percentile(took, 99)),
		num(float64(claimed)/float64(s.claims), 1, ""),
		secs(seeded),
		loads(l0),
	)
	if w.engine == "postgres" {
		plan, err := w.claimPlan(ctx, req)
		if err != nil {
			return res, err
		}
		res.notes = append(res.notes, fmt.Sprintf("claim plan (%s backlog %d):\n```\n%s\n```", kind, s.backlog, plan))
	}
	return res, nil
}

// warmClaims run before the timed ones.
const warmClaims = 5

// fill seeds the backlog and the runs the claims take, and returns how long
// the backlog took. A backlog of the claimed flow is taken from, when it is
// large enough.
func (s *claim) fill(ctx context.Context, w *wfStore) (seeded time.Duration, err error) {
	rec := newRecorder(0)
	fl := jobFlow(flowJob, rec)
	ready := (s.claims + warmClaims) * s.batch
	if s.backlog > 0 {
		src := jobFlow(flowBacklog, rec)
		if s.kind == "same" {
			src = fl
		}
		if seeded, err = w.seedClones(ctx, src, s.backlog, s.payload); err != nil {
			return 0, fmt.Errorf("backlog: %w", err)
		}
	}
	if s.kind != "same" || s.backlog < ready {
		enqueue := starter(fl, w.newEngine(engineStartOnly()...))
		if _, err := s.load(enqueue, nil).put(ctx, ready, kindTput); err != nil {
			return 0, fmt.Errorf("ready runs: %w", err)
		}
	}
	return seeded, w.analyze(ctx)
}

// timeClaims are the times of the claims, sorted, and how many runs they took.
func (s *claim) timeClaims(ctx context.Context, be *sqlstore.Backend, req backend.ClaimRequest) (took []time.Duration, claimed int, err error) {
	for range s.claims {
		t := time.Now()
		c, _, err := be.Claim(ctx, req)
		if err != nil {
			return nil, 0, err
		}
		took = append(took, time.Since(t))
		claimed += len(c)
	}
	slices.Sort(took)
	return took, claimed, nil
}

func mean(ds []time.Duration) time.Duration {
	var sum time.Duration
	for _, d := range ds {
		sum += d
	}
	return sum / time.Duration(len(ds))
}

// claimPlan is the plan of the statement by which a claim reads its due runs.
// One more claim, after the timed ones, shows the statement and its arguments:
// a copy of the text here would go wrong when the store changes. It runs on
// connections of its own, so the timed claims have no tracer.
func (w *wfStore) claimPlan(ctx context.Context, req backend.ClaimRequest) (string, error) {
	var read claimRead
	w.opts.tracer = &read
	s, err := w.connect()
	w.opts.tracer = nil
	if err != nil {
		return "", err
	}
	w.more = append(w.more, s) // closed with the store
	if _, _, err := s.Backend().Claim(ctx, req); err != nil {
		return "", fmt.Errorf("the claim to explain: %w", err)
	}
	if read.sql == "" {
		return "", fmt.Errorf("the claim ran no statement that starts with %q: change claimReadStart to what it runs now", claimReadStart)
	}
	rows, err := w.db().QueryContext(ctx, "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) "+read.sql, read.args...)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var l string
		if err := rows.Scan(&l); err != nil {
			return "", err
		}
		lines = append(lines, l)
	}
	return strings.Join(lines, "\n"), rows.Err()
}

// claimReadStart tells the read of due runs from the other statements of a
// claim.
const claimReadStart = "SELECT id, claim_at FROM "

// claimRead is a tracer that keeps the last read of due runs it sees. A claim
// reads one part of its index at a time, and here there is one part: one
// queue, flow, rank and version.
type claimRead struct {
	sql  string
	args []any
}

func (r *claimRead) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if !strings.HasPrefix(q.SQL, claimReadStart) {
		return ctx
	}
	r.sql, r.args = q.SQL, nil
	for _, a := range q.Args {
		if _, ok := a.(pgx.QueryResultFormatsByOID); ok { // an option database/sql's driver puts first
			continue
		}
		r.args = append(r.args, a)
	}
	return ctx
}

func (r *claimRead) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
