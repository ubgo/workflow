package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// StartTx implements engine.TxBackend: the runs are written in the
// caller's transaction and exist when it commits, or never. A call that makes
// no run, since one is refused or all exist, leaves the transaction as it was:
// nothing written, no row locked. On Postgres the transaction must be read
// committed.
//
// A start under a limit with SkipWhenFull locks the limit until the transaction
// ends, and a run that holds a slot of it cannot end or renew its lease
// meanwhile: commit well within the workers' lease. On SQLite any write
// transaction holds up every worker, so there this is so for every start.
func (b *Backend) StartTx(ctx context.Context, tx *sql.Tx, runs ...engine.NewRun) (out []engine.Created, err error) {
	if tx == nil {
		return nil, fmt.Errorf("%w: a nil *sql.Tx", ErrInvalid)
	}
	ctx = b.s.whole(ctx)
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+startPoint); err != nil {
		return nil, err
	}
	err = b.s.onTx(ctx, tx, func(ctx context.Context, x *sqlTx) error {
		out, err = b.createIn(ctx, x, runs)
		return err
	})
	if err != nil || !slices.ContainsFunc(out, func(c engine.Created) bool { return !c.Existing }) {
		if _, back := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+startPoint); back != nil {
			return nil, errors.Join(err, ignoreDone(back))
		}
	}
	if err != nil {
		out = nil
	}
	_, free := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+startPoint)
	return out, errors.Join(err, free)
}

// startPoint is the savepoint of StartTx. An app that has one of the same name
// keeps it: a savepoint hides an older one of its name until it is released.
const startPoint = "workflow_start"

// SettleTx implements engine.TxBackend: the settlement commits with the
// caller's own writes, or not at all. So do the changes it answers.
func (b *Backend) SettleTx(ctx context.Context, tx *sql.Tx, lease journal.Lease, s journal.Settlement) (cs []journal.Change, err error) {
	err = b.s.onTx(ctx, tx, func(ctx context.Context, x *sqlTx) error { cs, err = b.settle(ctx, x, lease, s, nil); return err })
	return committed(cs, err)
}
