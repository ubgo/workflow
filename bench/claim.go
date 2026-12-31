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

	"github.com/ubgo/workflow/engine/backend"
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

func (s *claim) run(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	rec := newRecorder(0)
	fl := jobFlow(flowJob, rec)
	const warmClaims = 5
	ready := (s.claims + warmClaims) * s.batch
	var seeded time.Duration
	if s.backlog > 0 {
		src := jobFlow(flowBacklog, rec)
		if s.kind == "same" {
			src = fl
		}
		if seeded, err = w.seedClones(ctx, src, s.backlog, s.payload); err != nil {
			return res, fmt.Errorf("backlog: %w", err)
		}
	}
	if s.kind != "same" || s.backlog < ready {
		enqueue := starter(fl, w.newEngine(engineStartOnly()...))
		if _, err := s.load(enqueue, nil).put(ctx, ready, kindTput); err != nil {
			return res, fmt.Errorf("ready runs: %w", err)
		}
	}
	if err := w.analyze(ctx); err != nil {
		return res, err
	}
	be := w.store.Backend()
	req := backend.ClaimRequest{Node: "bench", Flows: map[string]backend.ServedFlow{flowJob: {Versions: []backend.ServedVersion{{Version: 1}}}},
		Max: s.batch, Lease: time.Hour, LiveWithin: time.Minute}
	for range warmClaims {
		if _, _, err := be.Claim(ctx, req); err != nil {
			return res, err
		}
	}
	l0 := loadAverage()
	var (
		took    []time.Duration
		claimed int
	)
	for range s.claims {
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
	kind := s.kind
	if s.backlog == 0 {
		kind = "-"
	}
	res = one(txt(kind), count(s.backlog), count(s.claims), count(s.batch), dur(mean), dur(percentile(took, 50)), dur(percentile(took, 99)),
		num(float64(claimed)/float64(s.claims), 1, ""), secs(seeded), loads(l0))
	if w.engine == "postgres" {
		plan, err := w.explainClaim(ctx)
		if err != nil {
			return res, err
		}
		res.notes = append(res.notes, fmt.Sprintf("claim plan (%s backlog %d):\n```\n%s\n```", kind, s.backlog, plan))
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
