package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// operatorLease is how long an operator's lease lasts without a write.
const operatorLease = 5 * time.Minute

// Backend is the Store as an engine.Backend (design 6.2): the journal's
// rules are journal.Store's over the run tables, written once; this file
// and its siblings add what a backend owns: the key index, leases on the
// database's clock, the claim, the flow rows with their nodes and
// versions, limits, pauses and schedules.
type Backend struct {
	s *Store

	mu   sync.Mutex
	seen map[string]seenNode // flow and node: when this process last recorded the node
}

// seenNode is what this process last wrote of a node on a flow row.
type seenNode struct {
	at     time.Time
	served string
	within time.Duration // the LiveWithin of the claim that wrote it
}

// Backend returns the store as an engine.Backend.
func (s *Store) Backend() *Backend {
	return &Backend{s: s, seen: map[string]seenNode{}}
}

// Store is the store the backend runs on.
func (b *Backend) Store() *Store { return b.s }

// Has implements engine.Abilities: every optional ability this package has,
// and the reserved fields it keeps.
func (b *Backend) Has(c engine.Capability) bool {
	switch c {
	case engine.CapQueue, engine.CapPriority, engine.CapLabels:
		return true
	case engine.CapNotify:
		return b.s.listener != nil
	}
	return engine.Implements(b, c)
}

// Listen implements engine.Notifier with the store's Listener (WithListener)
// on its wake channel; without one it refuses, and Has(CapNotify) is false.
func (b *Backend) Listen(ctx context.Context, wake func()) error {
	if b.s.listener == nil {
		return fmt.Errorf("%w: no Listener (WithListener)", ErrInvalid)
	}
	if p, ok := b.s.listener.(PoolListener); ok && p.Pool() == b.s.db {
		b.s.listening.Add(1)
		defer b.s.listening.Add(-1)
	}
	return b.s.listener.Listen(ctx, b.s.WakeChannel(), wake)
}

// Now implements engine.Backend: the database's clock.
func (b *Backend) Now(ctx context.Context) (time.Time, error) { return b.s.Now(ctx) }

// Snapshot implements journal.Journal.
func (b *Backend) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	return b.s.Store.Snapshot(reading(ctx), run)
}

// Put implements journal.Journal.
func (b *Backend) Put(ctx context.Context, run workflow.RunID, lease journal.Lease, recs ...journal.Record) error {
	return b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		st, err := x.Run(run)
		if err != nil {
			return err
		}
		if err := b.operatorLeaseEnded(x, st); err != nil {
			return err
		}
		return b.s.Put(ctx, run, lease, recs...)
	})
}

// Reset implements journal.Journal: it ends the operator lease, and the run
// wins its limit slots again at its next claim.
func (b *Backend) Reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) (cs []journal.Change, err error) {
	asked := b.planReads(ctx, run, req)
	err = b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		st, err := x.lockDown(run, asked...) // the lock order (design 6.5)
		if err != nil {
			return err
		}
		if err := x.lockParentGroup(st); err != nil {
			return err
		}
		if err := b.operatorLeaseEnded(x, st); err != nil {
			return err
		}
		// The reset carries its commit time (6.5): the attempt's end and the
		// run's due time are the database's now in this transaction, never
		// the engine's reading in req.Now.
		if req.Now, err = x.now(); err != nil {
			return err
		}
		if cs, err = b.s.Store.Reset(ctx, run, lease, req); err != nil {
			return err
		}
		if err := x.release(run, false); err != nil {
			return err
		}
		x.rows[run].leaseUntil = 0
		return nil
	})
	return committed(cs, err)
}

// planReads are the runs below run whose effects a reset asks about, ended ones
// included: the reset reads them, and writes an operator's word into some, so
// it locks them ahead. It plans the reset once without a lock to find them; the
// write plans it again and alone decides, so an error here says nothing. A run
// that only the second plan meets is locked as it is met.
func (b *Backend) planReads(ctx context.Context, run workflow.RunID, req journal.ResetRequest) (ids []journal.RunID) {
	if !b.s.pg() {
		return nil
	}
	v, err := b.View(ctx, run)
	if err != nil {
		return nil
	}
	_, _ = journal.PlanReset(v, req, func(id journal.RunID) (journal.View, error) {
		ids = append(ids, id)
		return b.View(ctx, id)
	})
	return ids
}

// committed is a write's answer: the status changes of the try that
// committed, none with an error (design 6.2.2).
func committed(cs []journal.Change, err error) ([]journal.Change, error) {
	if err != nil {
		return nil, err
	}
	return cs, nil
}

// Deliver implements journal.Journal.
func (b *Backend) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	return b.s.Deliver(ctx, run, sig)
}

// Put is journal.Store's Put. When a refund was first made is compared with when
// other runs ended, so it is the time of this transaction, as those are.
func (s *Store) Put(ctx context.Context, run workflow.RunID, lease journal.Lease, recs ...journal.Record) error {
	return s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		st, err := x.Run(run)
		if err != nil {
			return err
		}
		var made []string
		for _, r := range recs {
			if st != nil && r.Compensates != "" && st.Calls[r.Key] == nil {
				made = append(made, r.Key)
			}
		}
		if err := s.Store.Put(ctx, run, lease, recs...); err != nil || len(made) == 0 {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		for _, key := range made {
			st.Calls[key].Record.Started = now
		}
		return nil
	})
}

// Settle is journal.Store's Settle. When the run's last pass ended is compared
// with when refunds were made, so it is the time of this transaction, whatever
// clock the host of an inline run gives.
func (s *Store) Settle(ctx context.Context, lease journal.Lease, set journal.Settlement) (cs []journal.Change, err error) {
	err = s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		now, err := x.now()
		if err != nil {
			return err
		}
		if set.Now.IsZero() {
			set.Now = now
		}
		if cs, err = s.Store.Settle(ctx, lease, set); err != nil {
			return err
		}
		x.passEnds(set.Now, now)
		return nil
	})
	return committed(cs, err)
}

// passEnds times the passes this transaction ended, by the host's clock, as its
// own time does.
func (x *sqlTx) passEnds(host, now time.Time) {
	for _, st := range x.runs {
		if !st.LastPass.IsZero() && st.LastPass.Equal(host) {
			st.LastPass = now
		}
	}
}

// hostKey is the ctx key of the time a host gave a write: table.Update times by
// it the passes the write ended (passEnds). Not in a transaction around the
// journal's: Begin keeps in this process that it holds the run, and takes that
// back only when its own write fails.
type hostKey struct{}

// Begin is journal.Store's Begin. It may find the run's last pass dead, whose
// end is timed as in Settle.
func (s *Store) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	return s.Store.Begin(context.WithValue(ctx, hostKey{}, req.Now), req)
}

// Reset is journal.Store's Reset, timed as Begin.
func (s *Store) Reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	return s.Store.Reset(context.WithValue(ctx, hostKey{}, req.Now), run, lease, req)
}

// Deliver is journal.Store's Deliver with the signal's arrival time read
// in the delivery's own transaction (design 6.5), when it has none.
func (s *Store) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) (cs []journal.Change, err error) {
	err = s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		if _, err := x.Run(run); err != nil { // locked first: the wait for it is not the arrival
			return err
		}
		if sig.At.IsZero() {
			if sig.At, err = x.now(); err != nil {
				return err
			}
		}
		cs, err = s.Store.Deliver(ctx, run, sig)
		return err
	})
	return committed(cs, err)
}

// Input implements journal.Journal.
func (b *Backend) Input(ctx context.Context, run workflow.RunID, key string) ([]byte, error) {
	return b.s.Store.Input(reading(ctx), run, key)
}

// View implements engine.Viewer.
func (b *Backend) View(ctx context.Context, run workflow.RunID) (journal.View, error) {
	return b.s.Store.View(reading(ctx), run)
}

// leased reports whether lease is the run's current one.
func leased(st *journal.RunState, lease journal.Lease) bool {
	return lease.Token != "" && strconv.Itoa(st.Token) == lease.Token
}

// notFound is the error for a run that is not there.
func notFound(ref any) error { return fmt.Errorf("%w: run %v", journal.ErrNotFound, ref) }

// rowCols are the columns Get, Query and the claim read to build a RunRow.
const rowCols = "id, flow, run_key, keep_key, library, status, queue, rank, lease_until, holder, source, tick, pruned, state"

// scanRow reads one row of rowCols into a RunRow, from the state blob
// without its records.
func scanRow(sc interface{ Scan(...any) error }) (engine.RunRow, error) {
	r, _, err := scanRowP(sc)
	return r, err
}

// scanRowP is scanRow that also says whether the row is a pruned kept key.
func scanRowP(sc interface{ Scan(...any) error }) (engine.RunRow, bool, error) {
	var (
		r                    engine.RunRow
		id, status           string
		keep, lib, pr, lease int64
		tick, prio           int64
		holder, source       sql.NullString
		blob                 []byte
	)
	if err := sc.Scan(&id, &r.Flow, &r.Key, &keep, &lib, &status, &r.Queue, &prio, &lease, &holder, &source, &tick, &pr, &blob); err != nil {
		return r, false, err
	}
	r.ID, r.Status = workflow.RunID(id), journal.RunStatus(status)
	if pr == 1 {
		var p prunedState
		if err := json.Unmarshal(blob, &p); err != nil {
			return r, false, fmt.Errorf("sqlstore: pruned run %s: %w", id, err)
		}
		return engine.RunRow{ID: r.ID, Flow: r.Flow, Key: r.Key, InputFP: p.InputFP, Status: r.Status}, true, nil
	}
	var c core
	if err := json.Unmarshal(blob, &c); err != nil {
		return r, false, fmt.Errorf("sqlstore: run %s: %w", id, err)
	}
	st := &c.State
	queue := r.Queue
	r = stateRow(st, len(c.Calls)+len(c.Signals))
	r.Queue, r.Priority, r.KeepKey, r.LibraryKey, r.Source, r.Tick = queue, int(-prio), keep == 1, lib == 1, source.String, fromNanos(tick)
	if st.Status == journal.RunRunning {
		r.LeaseEnd, r.Node = fromNanos(lease), holder.String
	}
	return r, false, nil
}

// Get implements engine.Backend.
func (b *Backend) Get(ctx context.Context, ref workflow.RunRef) (r engine.RunRow, err error) {
	s := b.s
	err = s.single(ctx, laneWork, func(ctx context.Context, q pooled) error {
		r, err = b.get(ctx, q, ref)
		return err
	})
	return r, err
}

// GetTx implements engine.TxBackend: Get on the app's connection alone.
func (b *Backend) GetTx(ctx context.Context, tx *sql.Tx, ref workflow.RunRef) (engine.RunRow, error) {
	if tx == nil {
		return engine.RunRow{}, fmt.Errorf("%w: a nil *sql.Tx", ErrInvalid)
	}
	return b.get(b.s.whole(ctx), tx, ref)
}

// get reads a run row with statements of q alone, a pool or a transaction.
func (b *Backend) get(ctx context.Context, q rowReader, ref workflow.RunRef) (engine.RunRow, error) {
	s := b.s
	one := func(cond string, args ...any) (engine.RunRow, error) {
		r, _, err := scanRowP(q.QueryRowContext(ctx, s.sql("SELECT "+rowCols+" FROM "+s.name(tblRuns)+" WHERE "+cond), args...))
		return r, err
	}
	var (
		r   engine.RunRow
		err error
	)
	if ref.ID != "" {
		r, err = one("id = ?", string(ref.ID))
	} else { // the run that holds the key now, else the latest run it named
		h := hashKey(ref.Flow, ref.Key)
		r, err = one("key_hash = ?", h)
		if err == nil && r.Status == journal.RunDone && !r.KeepKey && !r.LibraryKey && r.Instance != "" {
			// An operator holds the done run and its key, while the lease lasts.
			var now time.Time
			if now, err = s.timeOn(ctx, q); err != nil {
				return engine.RunRow{}, err
			}
			r, err = one("lease_until > ? AND key_hash = ?", nanos(now), h)
		}
		if errors.Is(err, sql.ErrNoRows) {
			r, err = one("key_ref = ? ORDER BY created_at DESC, id DESC LIMIT 1", h)
		}
	}
	if errors.Is(err, sql.ErrNoRows) || err == nil && ref.Flow != "" && r.Flow != ref.Flow {
		return engine.RunRow{}, notFound(ref)
	}
	return r, err
}

var (
	_ engine.Backend       = (*Backend)(nil)
	_ engine.Abilities     = (*Backend)(nil)
	_ engine.Notifier      = (*Backend)(nil)
	_ engine.Lister        = (*Backend)(nil)
	_ engine.Mover         = (*Backend)(nil)
	_ engine.Viewer        = (*Backend)(nil)
	_ engine.Limiter       = (*Backend)(nil)
	_ engine.Scheduler     = (*Backend)(nil)
	_ engine.Pauser        = (*Backend)(nil)
	_ engine.Querier       = (*Backend)(nil)
	_ engine.FlowVersioner = (*Backend)(nil)
	_ engine.BulkMover     = (*Backend)(nil)
	_ engine.Pruner        = (*Backend)(nil)
	_ engine.TxBackend     = (*Backend)(nil)
)
