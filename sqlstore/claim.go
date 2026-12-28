package sqlstore

import (
	"context"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// claimSlack is how many more candidates than asked a claim reads, for
// the few it may pass over (a key it does not hold).
const claimSlack = 8

// Claim implements engine.Backend. The node is recorded on each flow's row
// first, in its own write and at most once per quarter of LiveWithin;
// then one transaction reads the due runs from the claim index, locks them
// (SKIP LOCKED on Postgres, so two claimers never wait on each other), and
// leases each until the database's now plus the lease.
func (b *Backend) Claim(ctx context.Context, req engine.ClaimRequest) ([]engine.Claimed, error) {
	if err := b.serveAll(ctx, req); err != nil {
		return nil, err
	}
	if req.Max <= 0 || len(req.Flows) == 0 {
		return nil, nil
	}
	var out []engine.Claimed
	err := b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		out = out[:0]
		now, err := b.s.txNow(ctx, x.tx)
		if err != nil {
			return err
		}
		ids, err := b.candidates(x, req, now, req.Max+claimSlack)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if len(out) == req.Max {
				break
			}
			c, ok, err := b.take(ctx, x, id, req, now)
			if err != nil {
				return err
			}
			if ok {
				out = append(out, c)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// candidates reads up to n due runs a claim may take, by priority, then
// due time, from the claim index: claim_at is NULL for every run that is
// not due by its state, is paused or waits for a limit slot (C5).
func (b *Backend) candidates(x *sqlTx, req engine.ClaimRequest, now time.Time, n int) ([]workflow.RunID, error) {
	s := b.s
	where, args := servedWhere(req)
	q := "SELECT id FROM " + s.name(tblRuns) + " WHERE claim_at <= ? AND (" + where + ")"
	args = append([]any{nanos(now)}, args...)
	if len(req.Queues) > 0 {
		q += " AND queue IN (" + marks(len(req.Queues)) + ")"
		for _, qu := range req.Queues {
			args = append(args, qu)
		}
	}
	q += " ORDER BY rank, claim_at, id LIMIT ?"
	args = append(args, n)
	if s.pg() {
		q += " FOR UPDATE SKIP LOCKED"
	}
	ids, err := x.strings(q, args...)
	if err != nil {
		return nil, err
	}
	out := make([]workflow.RunID, len(ids))
	for i, id := range ids {
		out[i] = workflow.RunID(id)
	}
	return out, nil
}

// servedWhere is the condition "a body of this worker runs the run's pin"
// (engine.ServedFlow.Body, journal.Takes), per flow.
func servedWhere(req engine.ClaimRequest) (string, []any) {
	names := make([]string, 0, len(req.Flows))
	for name := range req.Flows {
		names = append(names, name)
	}
	sort.Strings(names)
	var (
		parts []string
		args  []any
	)
	for _, name := range names {
		var pins []string
		fargs := []any{name}
		for _, v := range req.Flows[name].Versions {
			pins = append(pins, "pin = ?")
			fargs = append(fargs, v.Version)
			if v.UpgradeFrom > 0 {
				pins = append(pins, "(pin >= ? AND pin < ?)")
				fargs = append(fargs, v.UpgradeFrom, v.Version)
			}
		}
		if len(pins) > 0 {
			parts = append(parts, "(flow = ? AND ("+strings.Join(pins, " OR ")+"))")
			args = append(args, fargs...)
		}
	}
	if len(parts) == 0 {
		return "1 = 0", nil
	}
	return strings.Join(parts, " OR "), args
}

// marks is n placeholders.
func marks(n int) string { return strings.TrimSuffix(strings.Repeat("?, ", n), ", ") }

// take leases one candidate to the claiming worker, under the journal's
// Begin rule, which also settles a run whose dead worker left a cancel
// request (no lease then).
func (b *Backend) take(ctx context.Context, x *sqlTx, id workflow.RunID, req engine.ClaimRequest, now time.Time) (engine.Claimed, bool, error) {
	st, err := x.Run(id)
	if err != nil || st == nil || !holds(req.Holds, st) {
		return engine.Claimed{}, false, err
	}
	f := req.Flows[st.Flow]
	body, ok := f.Body(st.Pin)
	if !ok {
		return engine.Claimed{}, false, nil
	}
	up := 0
	for _, v := range f.Versions {
		if v.Version == body {
			up = v.UpgradeFrom
		}
	}
	bg, err := b.s.Store.Begin(ctx, journal.BeginRequest{Run: st.Run, Flow: st.Flow, Version: body, UpgradeFrom: up, Input: st.StartInput,
		InputFP: st.StartFP, Dry: st.Dry, Now: now})
	if err != nil || bg.Lease == (journal.Lease{}) {
		return engine.Claimed{}, false, err
	}
	m := x.rows[id]
	m.leaseUntil, m.holder, m.blocked = nanos(now.Add(req.Lease)), req.Node, ""
	return engine.Claimed{Row: rowOf(st, m), Lease: bg.Lease, Body: body, Begun: bg}, true, nil
}

// holds reports whether a worker holding these values can work on the
// run: its key hash scheme and every key it was given back for.
func holds(have []string, st *journal.RunState) bool {
	if scheme, ok := strings.CutPrefix(st.KeyHash, "hmac-sha256/"); ok && !slices.Contains(have, "hash:"+scheme) {
		return false
	}
	for _, n := range st.NeedsKey {
		if !slices.Contains(have, n) {
			return false
		}
	}
	return true
}

// rowOf is a run's RunRow from its loaded state.
func rowOf(st *journal.RunState, m *rowMeta) engine.RunRow {
	r := engine.RunRow{ID: st.Run, Flow: st.Flow, Key: st.Key, Status: st.Status, Pin: st.Pin, Version: st.Version, PrevPin: st.PrevPin,
		InputFP: st.StartFP, KeyHash: st.KeyHash, FirstInstance: st.FirstInstance, Instance: st.Instance, Generation: st.Generation,
		Attempt: st.Attempt, Dry: st.Dry, Labels: st.Labels, DueAt: st.DueAt, CancelAsked: st.CancelAsked, BodyTries: st.BodyTries,
		BodyDefinite: st.BodyDefinite, Declines: st.Declines, NeedsKey: st.NeedsKey, Waits: st.Waits, Parent: st.Parent,
		Output: st.Output, OutputCodec: st.OutputCodec, Err: st.Err, Progress: st.Progress, Records: len(st.Calls) + len(st.Signals),
		Created: st.Created, Ended: st.Ended, KeepKey: m.keepKey, LibraryKey: m.library, Tick: fromNanos(m.tick), Queue: m.queue,
		Priority: int(m.priority), Source: m.source}
	if st.Status == journal.RunRunning {
		r.LeaseEnd, r.Node = fromNanos(m.leaseUntil), m.holder
	}
	return r
}
