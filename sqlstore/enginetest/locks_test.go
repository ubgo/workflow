package enginetest_test

import (
	"context"
	"database/sql"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
)

// holdRow locks a run's row in a transaction of its own until the answer is
// called.
func holdRow(t *testing.T, db *sql.DB, table string, id workflow.RunID) (release func()) {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("SELECT id FROM "+table+" WHERE id = $1 FOR UPDATE", string(id)); err != nil {
		t.Fatal(err)
	}
	return func() { _ = tx.Rollback() }
}

// stopWrites makes the write that when names (the time, event and condition of a
// row trigger on the runs of loc) wait for a lock, from inside its statement, until
// open is called, however short the write's own lock_timeout is. atIt waits for the
// first such write.
func stopWrites(t *testing.T, ctx context.Context, db *sql.DB, loc, when, cond string) (atIt, open func()) {
	t.Helper()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	lock := "hashtextextended('" + loc + "', 0)"
	exec("SELECT pg_advisory_lock(" + lock + ")")
	open = sync.OnceFunc(func() {
		if _, err := conn.ExecContext(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock("+lock+")"); err != nil {
			t.Errorf("let the write go on: %v", err)
		}
		_ = conn.Close()
	})
	t.Cleanup(func() {
		open()
		_, _ = db.ExecContext(context.Background(), "DROP FUNCTION IF EXISTS "+loc+"stop() CASCADE")
	})
	exec("CREATE FUNCTION " + loc + "stop() RETURNS trigger LANGUAGE plpgsql SET lock_timeout = 0 AS $$ BEGIN PERFORM pg_advisory_xact_lock_shared(" + lock +
		"); IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$")
	exec("CREATE TRIGGER stop " + when + " ON " + loc + "runs FOR EACH ROW " + cond + " EXECUTE FUNCTION " + loc + "stop()")
	atIt = func() {
		t.Helper()
		until(t, ctx, "a write to stop", func() bool {
			n := 0
			err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event = 'advisory' AND query LIKE '%' || $1 || '%'", loc).Scan(&n)
			return err == nil && n > 0
		})
	}
	return atIt, open
}

// lockWaits is how many statements on the tables of loc wait for a lock.
func lockWaits(ctx context.Context, db *sql.DB, loc string) (n int, err error) {
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%' || $1 || '%'", loc).Scan(&n)
	return n, err
}

// overOrWaits runs do beside a stopped write, until it is over or waits for a lock
// too. The answer waits for its end.
func overOrWaits(t *testing.T, ctx context.Context, db *sql.DB, loc string, do func() error) (end func()) {
	t.Helper()
	was, err := lockWaits(ctx, db, loc)
	if err != nil {
		t.Fatal(err)
	}
	over := make(chan error, 1)
	go func() { over <- do() }()
	until(t, ctx, "a call to be over, or to wait beside the stopped write", func() bool {
		n, err := lockWaits(ctx, db, loc)
		return err == nil && n > was || len(over) > 0
	})
	return func() {
		t.Helper()
		if err := <-over; err != nil {
			t.Fatal(err)
		}
	}
}
