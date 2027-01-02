package backend

import (
	"context"
	"database/sql"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// TxBackend is the interface of CapTx: runs written in a transaction of the app.
// Only a backend on an SQL database can have it. None of its methods commits or
// rolls back tx, so what they return is not certain before the app's commit.
type TxBackend interface {
	// GetTx is Backend.Get inside tx. The engine reads nothing on another
	// connection while it starts a run in tx: when the transactions of the app
	// use the whole pool, it would wait for a connection for ever.
	GetTx(ctx context.Context, tx *sql.Tx, ref workflow.RunRef) (RunRow, error)
	// StartTx is Backend.Create inside tx, with the same errors. After an error
	// the app can still use tx, and nothing of the call is in it.
	StartTx(ctx context.Context, tx *sql.Tx, runs ...NewRun) ([]Created, error)
	// SettleTx is Backend.Settle inside tx, with the same errors: the end of a
	// pass is saved together with rows of the app. After an error the app can still
	// use tx, and nothing of the call is in it. The engine does not call it yet: no flow
	// can ask for its end to be saved in a transaction of the app.
	SettleTx(ctx context.Context, tx *sql.Tx, lease journal.Lease, s journal.Settlement) ([]journal.Change, error)
}

// Notifier is the interface of CapNotify: a backend that notices when another
// process made work due, such as Postgres with LISTEN and NOTIFY.
type Notifier interface {
	// Listen calls wake each time there may be new work, and returns when ctx
	// ends. A call too many does no harm. When it returns an error earlier, the
	// engine logs it and calls Listen again after one Poll. Workers still poll,
	// so a notification that gets lost costs at most one Poll. An engine calls it once
	// while it has running workers, however many; a new call may come while the last
	// one returns. The Start of the last worker waits for its return, for about five
	// seconds.
	Listen(ctx context.Context, wake func()) error
}
