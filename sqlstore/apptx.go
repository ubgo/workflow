package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// StartTx implements backend.TxBackend: the runs are written in the
// caller's transaction and exist when it commits, or never. A call that makes
// no run, since one is refused, all exist or ctx ended, leaves nothing written
// and, on Postgres, no row locked, and the transaction can go on. There it must
// be read committed. On SQLite the call takes the file's one write lock also
// when it makes no run, and keeps it until the transaction ends.
//
// A start under a limit with SkipWhenFull locks the limit until the transaction
// ends, and a run that holds a slot of it cannot end meanwhile: commit well within
// the workers' lease. On SQLite no worker can write until then, whatever the start,
// and none can renew a lease.
//
// On Postgres a pause or an unpause of the run's flow, or of its queue, waits for the
// transaction to end, and other starts of that flow or queue then wait for the pause.
// Starts of other flows in other queues wait for neither, as long as the process has
// connections left: a start that waits keeps one of those for its work (gate). The ticks of schedules and the
// children that a worker starts in that flow or queue wait too, up to its lease for each try:
// commit soon, above all where flows and queues are paused while the app runs.
func (b *Backend) StartTx(ctx context.Context, tx *sql.Tx, runs ...backend.NewRun) (out []backend.Created, err error) {
	if tx == nil {
		return nil, fmt.Errorf("%w: a nil *sql.Tx", ErrInvalid)
	}
	p, err := b.s.savepoint(ctx, tx)
	if err != nil {
		return nil, err
	}
	// Another transaction may have made a run under one of the keys and committed
	// after this one had looked for it. The next try reads that run.
	err = retry(ctx, uniqueViolation, func() error {
		err := b.s.onTx(ctx, tx, func(x *sqlTx) (err error) {
			out, err = b.createIn(x, runs)
			return err
		})
		if uniqueViolation(err) {
			if back := p.back(ctx); back != nil {
				return back
			}
		}
		return err
	})
	err = keyTaken(err)
	made := err == nil && slices.ContainsFunc(out, func(c backend.Created) bool { return !c.Existing })
	if failed := p.end(ctx, made); failed != nil {
		return nil, errors.Join(err, failed)
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// errTakenKey is what StartTx says when each try lost the key to another run, which
// had ended and freed it again by the next.
var errTakenKey = errors.New("sqlstore: other transactions start runs under the same key all the time: start it again")

// keyTaken is what a caller of StartTx reads when the last try was lost to another
// run of the key too. err stays in it: ctx may have ended between two tries.
func keyTaken(err error) error {
	if !uniqueViolation(err) {
		return err
	}
	return fmt.Errorf("%w: %w", errTakenKey, err)
}

// savepoint is a point in the transaction of an app, to which a call that writes
// nothing goes back. The app can go on with the transaction then.
type savepoint struct {
	s  *Store
	tx *sql.Tx
}

// pointName names the savepoint. An app that has one of the same name keeps it: a
// savepoint hides an older one of its name until it is released.
const pointName = "workflow_call"

// undoWithin bounds the end of a savepoint, which no ctx of the caller bounds: it waits
// for no lock.
const undoWithin = 10 * time.Second

func (s *Store) savepoint(ctx context.Context, tx *sql.Tx) (savepoint, error) {
	p := savepoint{s: s, tx: tx}
	return p, p.exec(ctx, "SAVEPOINT ")
}

func (p savepoint) exec(ctx context.Context, do string) error {
	_, err := p.tx.ExecContext(p.s.whole(ctx), do+pointName)
	return err
}

// back undoes what was written since the savepoint, which stays.
func (p savepoint) back(ctx context.Context) error { return p.exec(ctx, "ROLLBACK TO SAVEPOINT ") }

// end releases the savepoint, and undoes first what was written since, unless keep. ctx
// may be over while the app's transaction goes on: what was written must still go then,
// or the app's commit saves what it was told is not there.
func (p savepoint) end(ctx context.Context, keep bool) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoWithin)
	defer cancel()
	if !keep {
		if err := p.back(ctx); err != nil {
			return ignoreDone(err)
		}
	}
	return p.exec(ctx, "RELEASE SAVEPOINT ")
}

// SettleTx implements backend.TxBackend: the settlement commits with the
// caller's own writes, or not at all. So do the changes it answers. After an error
// nothing of it is in tx, which can go on.
func (b *Backend) SettleTx(ctx context.Context, tx *sql.Tx, lease journal.Lease, s journal.Settlement) (cs []journal.Change, err error) {
	if tx == nil {
		return nil, fmt.Errorf("%w: a nil *sql.Tx", ErrInvalid)
	}
	p, err := b.s.savepoint(ctx, tx)
	if err != nil {
		return nil, err
	}
	err = b.s.onTx(ctx, tx, func(x *sqlTx) (err error) { cs, err = b.settle(x, lease, s); return err })
	if failed := p.end(ctx, err == nil); failed != nil {
		err = errors.Join(err, failed)
	}
	return committed(cs, err)
}

// onTx runs fn in the caller's own transaction (TxBackend) and saves
// every run it read or created there; the caller commits or rolls back.
func (s *Store) onTx(ctx context.Context, tx *sql.Tx, fn func(x *sqlTx) error) error {
	if tx == nil {
		return fmt.Errorf("%w: a nil *sql.Tx", ErrInvalid)
	}
	ctx = s.whole(ctx)
	if err := s.needsReadCommitted(ctx, tx); err != nil {
		return err
	}
	if err := s.lockWrite(ctx, tx); err != nil {
		return err
	}
	// On the app's connection: it may hold the pool's only one.
	if err := s.syncClockOn(ctx, tx); err != nil {
		return err
	}
	x := newTx(ctx, s, tx)
	x.ctx = context.WithValue(ctx, txKey{s}, x)
	x.oneTry = true
	if err := fn(x); err != nil {
		return err
	}
	if err := x.save(); err != nil {
		return err
	}
	return x.notifyDue()
}

// needsReadCommitted refuses an app's transaction on Postgres that reads from a
// snapshot (repeatable read, serializable). It would lock a limit's row or the
// pauses, and then read them as they were before the lock: a run would start
// past a full limit, or in a paused flow.
func (s *Store) needsReadCommitted(ctx context.Context, tx *sql.Tx) error {
	if !s.pg() {
		return nil
	}
	var level string
	if err := tx.QueryRowContext(ctx, "SELECT current_setting('transaction_isolation')").Scan(&level); err != nil {
		return err
	}
	if level != "read committed" && level != "read uncommitted" { // the same on Postgres
		return fmt.Errorf("%w: the transaction is %s, and a run can only start or settle in one that is read committed: begin it with sql.LevelReadCommitted", ErrInvalid, level)
	}
	return nil
}
