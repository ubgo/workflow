package sqlstore

import (
	"context"
	"database/sql"

	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// StartTx implements engine.TxBackend: the runs are written in the
// caller's transaction and exist when it commits, or never. A unique key
// that refuses one aborts the caller's transaction on Postgres; the
// caller runs it again, and the second try finds the run that won.
func (b *Backend) StartTx(ctx context.Context, tx *sql.Tx, runs ...engine.NewRun) ([]engine.Created, error) {
	var out []engine.Created
	err := b.s.onTx(ctx, tx, func(ctx context.Context, x *sqlTx) error {
		var err error
		out, err = b.createIn(ctx, x, runs)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// SettleTx implements engine.TxBackend: the settlement commits with the
// caller's own writes, or not at all. So do the changes it answers.
func (b *Backend) SettleTx(ctx context.Context, tx *sql.Tx, lease journal.Lease, s journal.Settlement) (cs []journal.Change, err error) {
	err = b.s.onTx(ctx, tx, func(ctx context.Context, x *sqlTx) error { cs, err = b.settle(ctx, x, lease, s, nil); return err })
	return committed(cs, err)
}
