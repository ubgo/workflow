package enginetest_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// busyFile opens the SQLite file at path in a journal mode, with a short wait
// for its lock.
func busyFile(t *testing.T, path, mode string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(100)&_pragma=journal_mode("+mode+")")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestCommitRefusedByAReader (SQLite): a reader that stays open past the busy
// timeout makes the COMMIT of a write fail when the file has a rollback
// journal (in WAL mode a reader never does). The store's write fails, and
// nothing of it stays: once the reader is gone, the store's own connection and
// another process write at once. modernc.org/sqlite before v1.46.1 leaves the
// connection inside the refused transaction, with the file locked for every
// process, and the pool hands it out again.
func TestCommitRefusedByAReader(t *testing.T) {
	for _, mode := range []string{"DELETE", "WAL"} {
		for _, what := range []string{"a write", "Migrate", "one statement"} {
			t.Run(mode+"/"+what, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				path := enginetest.SQLite().Loc(t)
				db, reader, other := busyFile(t, path, mode), busyFile(t, path, mode), busyFile(t, path, mode)
				db.SetMaxOpenConns(1)
				open := func(prefix string) *sqlstore.Store {
					s, err := sqlstore.Open(db, sqlite.Dialect{}, sqlstore.WithTablePrefix(prefix))
					if err != nil {
						t.Fatal(err)
					}
					return s
				}
				s := open("flow_")
				if err := s.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				rows, err := reader.QueryContext(ctx, "SELECT name FROM sqlite_master")
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				if !rows.Next() {
					t.Fatal("no table to read")
				}
				write := func(ctx context.Context) error { _, err := s.Backend().Create(ctx, planRun()); return err }
				if what == "Migrate" {
					write = func(ctx context.Context) error { return open("other_").Migrate(ctx) }
				}
				short, stop := context.WithTimeout(ctx, 5*time.Second) // Migrate tries again until its ctx ends
				defer stop()
				if what == "one statement" { // as the outbox writes: no transaction to leave open
					if _, err := db.ExecContext(ctx, "CREATE TABLE note (id INTEGER)"); (err != nil) != (mode == "DELETE") {
						t.Fatalf("beside an open reader: %v", err)
					}
				} else if err := write(short); (err != nil) != (mode == "DELETE") {
					t.Fatalf("beside an open reader: %v", err)
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
				if _, err := other.ExecContext(ctx, "CREATE TABLE app (id INTEGER)"); err != nil {
					t.Errorf("another process, after the reader is gone: %v", err)
				}
				if err := write(ctx); err != nil {
					t.Errorf("the same write, after the reader is gone: %v", err)
				}
				if err := s.Migrate(ctx); err != nil {
					t.Errorf("Migrate, after the reader is gone: %v", err)
				}
				count := func(of, q string, want int) {
					var n int
					if err := db.QueryRowContext(ctx, q).Scan(&n); err != nil || n != want {
						t.Errorf("%d %s, %v; want %d: a refused write leaves nothing", n, of, err, want)
					}
				}
				kept := map[string]int{"DELETE": 0, "WAL": 1}[mode] // of what was written beside the reader
				switch what {
				case "a write":
					count("runs", "SELECT COUNT(*) FROM flow_runs", kept+1)
				case "one statement":
					count("tables of the statement", "SELECT COUNT(*) FROM sqlite_master WHERE name = 'note'", kept)
				}
			})
		}
	}
}
