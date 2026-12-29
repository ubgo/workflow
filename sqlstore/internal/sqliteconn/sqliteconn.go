// Package sqliteconn puts SQLite connections back in order after a
// transaction that could not end.
//
// SQLite refuses a COMMIT with SQLITE_BUSY while a reader holds the file (in
// any journal mode but WAL) and keeps the transaction open, so that it can be
// tried again. database/sql does not know: it takes the transaction for ended
// and puts the connection back in the pool. modernc.org/sqlite before v1.46.1
// does not roll it back either, so the file stays locked for every process, and
// what the pool runs on the connection next joins the refused transaction.
package sqliteconn

import (
	"context"
	"database/sql"
	"database/sql/driver"
)

// End ends a transaction left open on conn. A connection that still cannot
// begin one after that is closed and leaves the pool.
func End(ctx context.Context, conn *sql.Conn) {
	ctx = context.WithoutCancel(ctx)
	_, _ = conn.ExecContext(ctx, "ROLLBACK") // an error says that none was open
	_, err := conn.ExecContext(ctx, "BEGIN")
	if err == nil {
		_, err = conn.ExecContext(ctx, "ROLLBACK")
	}
	if err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
}
