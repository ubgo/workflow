package backend

import (
	"context"
	"database/sql"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// TxBackend is the optional ability CapTx names (SQL backends only).
type TxBackend interface {
	// GetTx is Get, read inside the app's transaction: the engine reads nothing
	// on another connection while it starts a run in tx, since a pool the
	// app's transactions have used up would never hand one out.
	GetTx(ctx context.Context, tx *sql.Tx, ref workflow.RunRef) (RunRow, error)
	StartTx(ctx context.Context, tx *sql.Tx, runs ...NewRun) ([]Created, error)
	// The changes both answer are not committed yet: the engine announces none.
	SettleTx(ctx context.Context, tx *sql.Tx, lease journal.Lease, s journal.Settlement) ([]journal.Change, error)
}

// Notifier is the optional ability CapNotify names: a backend that hears
// when another process may have made work due (Postgres LISTEN/NOTIFY, Redis
// pub/sub). Listen blocks until ctx ends and calls wake each time; an error
// before ctx ends is logged and Listen is called again after one poll.
// Polling stays the fallback, so a lost notification costs at most one poll.
type Notifier interface {
	Listen(ctx context.Context, wake func()) error
}
