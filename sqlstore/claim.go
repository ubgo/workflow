package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// claimSlack is how many more candidates than asked a claim reads, for the few
// it may pass over (a key it does not hold) or another claim has. When they are
// not enough it reads again, four times as many, claimReads times in all.
const (
	claimSlack = 8
	claimReads = 4
)

// claimMax bounds the runs of one claim, whatever Max asks: the lease of
// every run of a claim counts from the claim's start, and the claim leases
// them one by one, so a worker with thousands of free slots on a busy
// database could spend more than the lease before it starts the first pass,
// while other workers already take the runs back. The engine claims again at
// once while a claim finds work and slots are free.
const claimMax = 100

// Claim implements backend.Backend. The node is recorded on each flow's row
// first, in its own write and at most once per quarter of LiveWithin;
// then one transaction reads the due runs from the claim index, locks as many
// as it takes (SKIP LOCKED on Postgres, so two claimers never wait), and
// leases each until the database's now plus the lease. One call takes at most
// claimMax runs. Before that it finishes what writes that died left behind
// (finishOthers), whatever the worker serves and also when Max is 0.
func (b *Backend) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if err := b.serveAll(ctx, req); err != nil {
		return nil, nil, err
	}
	begun := time.Now()
	ended, err := b.finishOthers(ctx)
	if err != nil {
		return nil, nil, err
	}
	if req.Max <= 0 || len(req.Flows) == 0 || time.Since(begun) > max(2*deadBudget, req.Lease/4) { // the engine counts the leases of this claim from its start
		return nil, ended, nil
	}
	req.Max = min(req.Max, claimMax)
	var out []backend.Claimed
	err = b.s.inTxLane(ctx, laneClaim, func(ctx context.Context, x *sqlTx) error {
		out = nil
		now, err := x.now()
		if err != nil {
			return err
		}
		out, err = b.takeDue(ctx, x, req, now)
		return err
	})
	if err != nil {
		if len(ended) > 0 { // committed already: told now
			b.s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a claim ended the runs of dead workers and took none", slog.String("error", err.Error()))
			return nil, ended, nil
		}
		return nil, nil, err
	}
	return out, ended, nil
}

// takeDue takes up to req.Max due runs. It locks no more than it still needs,
// on Postgres past the ones other claims have: every run it locked and did not
// take would be hidden from the other workers, which then find nothing and sleep
// until their next poll beside due runs.
func (b *Backend) takeDue(ctx context.Context, x *sqlTx, req backend.ClaimRequest, now time.Time) (out []backend.Claimed, err error) {
	seen := map[workflow.RunID]bool{}
	n := req.Max + claimSlack
	for range claimReads {
		ids, err := b.candidates(x, req, now, n)
		if err != nil {
			return nil, err
		}
		last := len(ids) < n // no other run is due
		for len(out) < req.Max {
			ids = slices.DeleteFunc(ids, func(id workflow.RunID) bool { return seen[id] })
			mine, err := x.lockDue(ids, now, req.Max-len(out))
			if err != nil {
				return nil, err
			}
			if len(mine) == 0 {
				break
			}
			for _, id := range mine {
				seen[id] = true
				c, ok, err := b.take(ctx, x, id, req, now)
				if err != nil {
					return nil, err
				}
				if ok {
					out = append(out, c)
				}
			}
		}
		if last || len(out) == req.Max {
			break
		}
		n *= 4
	}
	return out, nil
}

// lockDue locks the first n of ids, in their order, that are still due and that
// no other transaction has. On SQLite, where one transaction writes at a time,
// that is the first n.
func (x *sqlTx) lockDue(ids []workflow.RunID, now time.Time, n int) ([]workflow.RunID, error) {
	if !x.s.pg() || len(ids) == 0 {
		return ids[:min(n, len(ids))], nil
	}
	s := x.s
	size := 1 // a power of two, the last id repeated: a connection keeps a plan per statement text
	for size < len(ids) {
		size *= 2
	}
	args := make([]any, 0, size+2)
	for i := range size {
		args = append(args, string(ids[min(i, len(ids)-1)]))
	}
	rows, err := x.tx.QueryContext(x.ctx, s.sql("SELECT id FROM "+s.name(tblRuns)+" WHERE id IN ("+marks(size)+") AND claim_at <= ? ORDER BY rank, claim_at, id LIMIT ? FOR UPDATE SKIP LOCKED"),
		append(args, nanos(now), n)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []workflow.RunID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, workflow.RunID(id))
	}
	return out, rows.Err()
}

// candidates reads up to n due runs a claim may take, by priority, then
// due time, from the claim index (queue, needs, flow, rank, pin, claim_at):
// claim_at is NULL for every run that is not due by its state, is paused or
// waits for a limit slot (C5). The claim walks the index one part at a
// time: the queues it serves (all of them, one probe each, when it names
// none), in each the needs values the worker holds (one probe each; a value
// it does not hold is never read), in each the flows it serves (a flow it
// does not serve is never read), in each the ranks (one probe each), in
// each the pins a body here runs (servedPins), and reads one range of due
// rows per part. A row that is not due (running
// under a lease, delayed, ended), or due for a flow this worker does not
// run, is never scanned, so a claim costs the same with a million of them
// as with none (6.9); a due run at a pin no body here runs is never read
// either. The parts' rows are merged by rank, due time and id.
func (b *Backend) candidates(x *sqlTx, req backend.ClaimRequest, now time.Time, n int) ([]workflow.RunID, error) {
	s := b.s
	queues := slices.Clone(req.Queues)
	if len(queues) == 0 {
		var err error
		if queues, err = x.distinct("queue", "", nil); err != nil {
			return nil, err
		}
	}
	slices.Sort(queues)
	queues = slices.Compact(queues)
	flows := servedFlows(req)
	rng := s.sql("SELECT id, claim_at FROM " + s.name(tblRuns) + " WHERE queue = ? AND needs = ? AND flow = ? AND rank = ? AND pin = ? AND claim_at <= ?" +
		" ORDER BY claim_at, id LIMIT ?")
	var got []candidate
	for _, q := range queues {
		needs, err := x.distinct("needs", "queue = ?", []any{q})
		if err != nil {
			return nil, err
		}
		for _, nv := range needs {
			if !holdsNeeds(req.Holds, nv) {
				continue
			}
			for _, f := range flows {
				ranks, err := x.distinctInt("rank", "queue = ? AND needs = ? AND flow = ?", []any{q, nv, f.name})
				if err != nil {
					return nil, err
				}
				for _, r := range ranks {
					if better(got, r) >= n { // every later rank of this part comes after n runs already read
						break
					}
					pins, err := x.servedPins(q, nv, f, r)
					if err != nil {
						return nil, err
					}
					for _, p := range pins {
						rows, err := x.tx.QueryContext(x.ctx, rng, q, nv, f.name, r, p, nanos(now), n)
						if err != nil {
							return nil, err
						}
						for rows.Next() {
							c := candidate{rank: r}
							if err := rows.Scan(&c.id, &c.at); err != nil {
								_ = rows.Close()
								return nil, err
							}
							got = append(got, c)
						}
						if err := errors.Join(rows.Err(), rows.Close()); err != nil {
							return nil, err
						}
					}
				}
			}
		}
	}
	slices.SortFunc(got, candidate.compare)
	out := make([]workflow.RunID, 0, min(n, len(got)))
	for _, c := range got[:min(n, len(got))] {
		out = append(out, workflow.RunID(c.id))
	}
	return out, nil
}

// candidate is one due row a part of the claim index gave.
type candidate struct {
	id   string
	rank int64
	at   int64
}

// compare is the order runs are claimed in.
func (c candidate) compare(d candidate) int {
	return cmp.Or(cmp.Compare(c.rank, d.rank), cmp.Compare(c.at, d.at), strings.Compare(c.id, d.id))
}

// better counts the rows already read whose rank comes before r.
func better(got []candidate, r int64) int {
	n := 0
	for _, c := range got {
		if c.rank < r {
			n++
		}
	}
	return n
}

// holdsNeeds reports whether a worker holding have opens runs whose needs
// column is needs (needsOf).
func holdsNeeds(have []string, needs string) bool {
	if needs == "" {
		return true
	}
	for _, n := range strings.Split(needs, "\n") {
		if !slices.Contains(have, n) {
			return false
		}
	}
	return true
}

// distinct lists the distinct values of the text column col among the run
// rows that match cond, in order: one index probe per value (a loose index
// scan), however many rows each value has.
func (x *sqlTx) distinct(col, cond string, args []any) ([]string, error) {
	s := x.s
	base := "SELECT " + col + " FROM " + s.name(tblRuns) + " WHERE "
	if cond != "" {
		base += cond + " AND "
	}
	first := s.sql(strings.TrimSuffix(strings.TrimSuffix(base, " AND "), " WHERE ") + " ORDER BY " + col + " LIMIT 1")
	next := s.sql(base + col + " > ? ORDER BY " + col + " LIMIT 1")
	var out []string
	for {
		var v string
		var err error
		if len(out) == 0 {
			err = x.tx.QueryRowContext(x.ctx, first, args...).Scan(&v)
		} else {
			err = x.tx.QueryRowContext(x.ctx, next, append(slices.Clone(args), out[len(out)-1])...).Scan(&v)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
}

// distinctInt is distinct for an integer column.
func (x *sqlTx) distinctInt(col, cond string, args []any) ([]int64, error) {
	s := x.s
	base := "SELECT " + col + " FROM " + s.name(tblRuns) + " WHERE " + cond
	first := s.sql(base + " ORDER BY " + col + " LIMIT 1")
	next := s.sql(base + " AND " + col + " > ? ORDER BY " + col + " LIMIT 1")
	var out []int64
	for {
		var v int64
		var err error
		if len(out) == 0 {
			err = x.tx.QueryRowContext(x.ctx, first, args...).Scan(&v)
		} else {
			err = x.tx.QueryRowContext(x.ctx, next, append(slices.Clone(args), out[len(out)-1])...).Scan(&v)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
}

// servedFlow is one flow a claim serves and the condition "a body of this
// worker runs the run's pin" for it (backend.ServedFlow.Body, journal.Takes).
type servedFlow struct {
	name   string
	exact  []int64    // pins a body runs as they are
	ranges [][2]int64 // [from, to): pins a body upgrades (UpgradeFrom)
}

// servedPins lists the pins of one part of the claim index (queue, needs
// value, flow, rank) that a body of this worker runs: each exact pin, and
// the pins present in each upgrade range, one probe each. A pin no body
// here runs is never read, so due runs of a version this worker does not
// serve cost nothing however many there are (6.9).
func (x *sqlTx) servedPins(q, needs string, f servedFlow, rank int64) ([]int64, error) {
	pins := slices.Clone(f.exact)
	for _, r := range f.ranges {
		in, err := x.distinctInt("pin", "queue = ? AND needs = ? AND flow = ? AND rank = ? AND pin >= ? AND pin < ?", []any{q, needs, f.name, rank, r[0], r[1]})
		if err != nil {
			return nil, err
		}
		pins = append(pins, in...)
	}
	slices.Sort(pins)
	return slices.Compact(pins), nil
}

// servedFlows lists the flows a claim serves, by name, with the pins each
// runs; a flow with no version is left out.
func servedFlows(req backend.ClaimRequest) []servedFlow {
	names := make([]string, 0, len(req.Flows))
	for name := range req.Flows {
		names = append(names, name)
	}
	sort.Strings(names)
	var out []servedFlow
	for _, name := range names {
		f := servedFlow{name: name}
		for _, v := range req.Flows[name].Versions {
			f.exact = append(f.exact, int64(v.Version))
			if v.UpgradeFrom > 0 && v.UpgradeFrom < v.Version {
				f.ranges = append(f.ranges, [2]int64{int64(v.UpgradeFrom), int64(v.Version)})
			}
		}
		if len(f.exact) > 0 {
			out = append(out, f)
		}
	}
	return out
}

// marks is n placeholders.
func marks(n int) string { return strings.TrimSuffix(strings.Repeat("?, ", n), ", ") }

// take leases one candidate to the claiming worker, under the journal's
// Begin rule. A run whose dead worker left a cancel request is never a
// candidate: endDead ends it.
func (b *Backend) take(ctx context.Context, x *sqlTx, id workflow.RunID, req backend.ClaimRequest, now time.Time) (backend.Claimed, bool, error) {
	st, err := x.Run(id)
	var bad *unreadableError
	if errors.As(err, &bad) {
		return backend.Claimed{}, false, b.passOver(x, bad, now)
	}
	if err != nil || st == nil || !holds(req.Holds, st) {
		return backend.Claimed{}, false, err
	}
	f := req.Flows[st.Flow]
	body, ok := f.Body(st.Pin)
	if !ok {
		return backend.Claimed{}, false, nil
	}
	up := 0
	for _, v := range f.Versions {
		if v.Version == body {
			up = v.UpgradeFrom
		}
	}
	bg, err := b.s.Store.Begin(ctx, journal.BeginRequest{Run: st.Run, Flow: st.Flow, Version: body, UpgradeFrom: up, Input: st.StartInput,
		InputFP: st.StartFP, Dry: st.Dry, Now: now})
	if err != nil || bg.Lease == (journal.Lease{}) { // refused
		return backend.Claimed{}, false, err
	}
	m := x.rows[id]
	x.passWake(m) // a dead worker's: a run that kills each worker keeps no slot from the others
	// A waiter claimed because it was offered a slot; one that only asks again at
	// its recheck time took no offer.
	if m.blocked != "" && (m.recheck == 0 || m.claimAt < m.recheck) {
		m.woken = m.blocked
	}
	m.leaseUntil, m.holder, m.blocked, m.recheck, m.outside = nanos(now.Add(req.Lease)), req.Node, "", 0, 0
	m.taken = true // its admission passes the wake on (woken)
	return backend.Claimed{Row: rowOf(st, m), Lease: bg.Lease, Body: body, Begun: bg}, true, nil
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

// stateRow is the part of a RunRow its journal state holds: the one list
// of those fields, shared by every read (TestStateRowCarriesEveryField).
func stateRow(st *journal.RunState, records int) backend.RunRow {
	return backend.RunRow{ID: st.Run, Flow: st.Flow, Key: st.Key, Status: st.Status, Pin: st.Pin, Version: st.Version, PrevPin: st.PrevPin,
		InputFP: st.StartFP, KeyHash: st.KeyHash, FirstInstance: st.FirstInstance, Instance: st.Instance, Generation: st.Generation,
		Attempt: st.Attempt, Dry: st.Dry, Labels: st.Labels, DueAt: st.DueAt, CancelAsked: st.CancelAsked, BodyTries: st.BodyTries,
		BodyDefinite: st.BodyDefinite, BodyUnsure: st.BodyUnsure, Declines: st.Declines, NeedsKey: st.NeedsKey, Waits: st.Waits, Parent: st.Parent,
		Output: st.Output, OutputCodec: st.OutputCodec, Err: st.Err, Progress: st.Progress, Records: records,
		Created: st.Created, Ended: st.Ended, ChangedBy: st.ChangedBy}
}

// rowOf is a run's RunRow from its loaded state.
func rowOf(st *journal.RunState, m *rowMeta) backend.RunRow {
	r := stateRow(st, len(st.Calls)+len(st.Signals))
	r.KeepKey, r.LibraryKey, r.Tick, r.Queue, r.Priority, r.Source = m.keepKey, m.library, fromNanos(m.tick), m.queue, int(m.priority), m.source
	if st.Status == journal.RunRunning {
		r.LeaseEnd, r.Node = fromNanos(m.leaseUntil), m.holder
	}
	return r
}
