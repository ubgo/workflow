package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// renewSQL sets the end of a lease: that time four times, the run and its token.
const renewSQL = `UPDATE {runs}
	SET lease_until = ?,
		dead_at = CASE WHEN cancel_asked = 1 THEN CAST(? AS BIGINT) END,
		wake_at = ?,
		claim_at = ` + claimWhileRunningSQL + `
	WHERE id = ? AND token = ? AND status = 'running'
	RETURNING cancel_asked, flow, holder`

// Renew implements backend.Backend: one statement fenced by the lease token
// sets the lease's end from the database's clock and reads the
// cancel request, without reading the run's state.
func (b *Backend) Renew(ctx context.Context, run workflow.RunID, lease journal.Lease, d time.Duration) (bool, error) {
	token, err := strconv.ParseInt(lease.Token, 10, 64)
	if err != nil || lease.Token == "" {
		return false, journal.ErrLeaseLost
	}
	s := b.s
	var (
		cancel int64
		flow   string
		holder sql.NullString
		listed bool // the node has a row
	)
	err = s.inTxLane(ctx, laneRenew, func(x *sqlTx) error {
		now, err := x.now()
		if err != nil {
			return err
		}
		end := nanos(now.Add(d))
		var nums dbx.Numbers
		err = x.queryRow(renewSQL, end, end, end, end, string(run), token).Scan(nums.Into("cancel_asked", &cancel), &flow, &holder)
		if errors.Is(err, sql.ErrNoRows) {
			return b.lost(x, run)
		}
		if err != nil {
			return err
		}
		if err := nums.Take(); err != nil {
			return &unreadableError{run: run, err: err}
		}
		listed, err = b.renewed(x, now, flow, holder.String) // the node's time, in the same write
		return err
	})
	if err != nil {
		return false, err
	}
	b.renewedAt(flow, holder.String, listed)
	return cancel == 1, nil
}

// leaseOver reports whether a run this transaction read is running under a
// lease that has run out: its worker is dead, whether or not a claim came yet.
// No lease end is a pass of RunInline, which has none.
func (x *sqlTx) leaseOver(id journal.RunID, now time.Time) bool {
	st, m := x.runs[id], x.rows[id]
	return st != nil && st.Status == journal.RunRunning && m.leaseUntil != 0 && m.leaseUntil <= nanos(now)
}

// lost is the error of a fenced write that changed no row: the run is not
// there, or another lease holds it.
func (b *Backend) lost(x *sqlTx, run workflow.RunID) error {
	var n int
	if err := x.queryRow("SELECT COUNT(*) FROM {runs} WHERE id = ? AND pruned = 0", string(run)).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return notFound(run)
	}
	return journal.ErrLeaseLost
}

// AcquireForOperator implements backend.Backend.
func (b *Backend) AcquireForOperator(ctx context.Context, run workflow.RunID) (journal.Lease, error) {
	var lease journal.Lease
	// Keyed: a reset of a done run takes its key back, and a start of the
	// same key that commits first makes the insert of the key fail; the
	// write then runs again and keyFree names the run that won (ErrExists).
	err := b.s.inTxKeyed(ctx, func(x *sqlTx) error {
		st, err := x.Run(run)
		if err != nil {
			return err
		}
		now, err := x.now() // the database's time, not the estimate
		if err != nil {
			return err
		}
		switch {
		case st == nil:
			return notFound(run)
		case st.Status == journal.RunCancelled:
			return fmt.Errorf("%w: run %s", journal.ErrRunEnded, run)
		case st.Status == journal.RunRunning:
			return fmt.Errorf("%w: run %s is running", journal.ErrLeaseLost, run)
		case st.Operator && x.rows[run].leaseUntil > nanos(now):
			return fmt.Errorf("%w: an operator holds run %s", journal.ErrLeaseLost, run)
		}
		if st.Status == journal.RunDone && st.Key != "" {
			if err := b.keyFree(x, st); err != nil {
				return err
			}
		}
		bg, err := b.s.rules.Begin(x.ctx, journal.BeginRequest{Run: run, Operator: true, Now: now})
		if err != nil {
			return err
		}
		x.rows[run].leaseUntil = nanos(now.Add(journal.OperatorLease))
		lease = bg.Lease
		return nil
	})
	return lease, err
}

// keyFree refuses a done run whose key another run holds now: a reset would make two
// runs of one key. A hold whose operator died is ended first, as a start of the key
// does (byKey), and saved at once: the unique key_hash is free then.
func (b *Backend) keyFree(x *sqlTx, st *journal.RunState) error {
	var (
		id     string
		pruned bool
	)
	err := x.queryRow("SELECT id, pruned = 1 FROM {runs} WHERE key_hash = ? AND id <> ?", hashKey(st.Flow, st.Key), string(st.Run)).Scan(&id, &pruned)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil
	case err != nil:
		return err
	}
	taken := fmt.Errorf("%w: run %s holds key %q now", journal.ErrExists, id, st.Key)
	if pruned {
		return taken
	}
	other, err := x.Run(workflow.RunID(id))
	if err != nil {
		return err
	}
	if other == nil {
		return taken // pruned since: the next call sees how it stands
	}
	if free, err := b.endOperatorHold(x, other); err != nil {
		return err
	} else if !free {
		return taken
	}
	return x.saveFrom(slices.Index(x.order, other.Run))
}

// endedHoldSQL is the condition that a row has its key only because an operator held the
// done run, and that this lease is over: the key is free. Its argument is the time now.
// Every read of key_hash that is not followed by endOperatorHold has to leave out such
// a row.
const endedHoldSQL = "(status = '" + string(journal.RunDone) + "' AND pruned = 0 AND keep_key = 0 AND library = 0 AND lease_until <= ?)"

// endOperatorHold frees the key of a done run whose operator lease has
// ended. An operator holds a done run's key only while it may still reset the
// run, so an operator that died does not hold it for good. The token moves on,
// so a late write of the operator is refused, and the save writes the row
// without the key. free reports whether the key is free now.
func (b *Backend) endOperatorHold(x *sqlTx, st *journal.RunState) (free bool, err error) {
	m := x.rows[st.Run]
	if !st.Operator || st.Status != journal.RunDone || m.kept() {
		return false, nil
	}
	now, err := x.now()
	if err != nil {
		return false, err
	}
	if m.leaseUntil > nanos(now) {
		return false, nil
	}
	st.Operator = false
	st.Token++
	m.leaseUntil = 0
	return true, nil
}

// operatorLeaseEnded refuses a write under an operator lease whose time is
// up: the key it held may be another run's by now.
func (b *Backend) operatorLeaseEnded(x *sqlTx, st *journal.RunState) error {
	if st == nil || !st.Operator {
		return nil
	}
	now, err := x.now()
	if err != nil {
		return err
	}
	if x.rows[st.Run].leaseUntil <= nanos(now) {
		return fmt.Errorf("%w: the operator lease on run %s has ended", journal.ErrLeaseLost, st.Run)
	}
	return nil
}

// leased reports whether lease is the run's current one.
func leased(st *journal.RunState, lease journal.Lease) bool {
	return lease.Token != "" && strconv.FormatInt(st.Token, 10) == lease.Token
}
