// Package enginetest opens sqlstore on real databases for tests: SQLite in
// a file of the test's own, and Postgres (WFTEST_PG_DSN) under a table
// prefix of the test's own, whose tables are dropped after.
package enginetest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib" // registers "pgx"
	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow/sqlstore"
	_ "modernc.org/sqlite" // registers "sqlite"
)

// EnvPostgres names the Postgres the tests run on; unset, they skip it.
const EnvPostgres = "WFTEST_PG_DSN"

// Engine opens stores on one database engine.
type Engine struct {
	Name string
	// Open opens a store at loc: a file path on SQLite, a table prefix on
	// Postgres. The same loc opens the same tables again.
	Open func(t testing.TB, loc string, opts ...sqlstore.Option) *sqlstore.Store
	// Loc is a new place for one test's store; its tables are removed when
	// the test ends.
	Loc func(t testing.TB) string
}

// Engines are SQLite always, and Postgres when EnvPostgres is set.
func Engines() []Engine {
	out := []Engine{SQLite()}
	if dsn := os.Getenv(EnvPostgres); dsn != "" {
		out = append(out, Postgres(dsn))
	}
	return out
}

// SQLite opens stores in files.
func SQLite() Engine {
	return Engine{
		Name: "sqlite",
		Open: func(t testing.TB, path string, opts ...sqlstore.Option) *sqlstore.Store {
			s, err := OpenSQLite(path, opts...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.DB().Close() })
			return s
		},
		Loc: func(t testing.TB) string { return filepath.Join(t.TempDir(), "runs.db") },
	}
}

// OpenSQLite opens and migrates the store in a SQLite file.
func OpenSQLite(path string, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)")
	if err != nil {
		return nil, err
	}
	return migrated(db, sqlite.Dialect{}, opts...)
}

// Postgres opens stores on the Postgres at dsn, one table prefix each.
func Postgres(dsn string) Engine {
	return Engine{
		Name: "postgres",
		Open: func(t testing.TB, prefix string, opts ...sqlstore.Option) *sqlstore.Store {
			s, err := OpenPostgres(dsn, prefix, opts...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.DB().Close() })
			return s
		},
		Loc: func(t testing.TB) string {
			p := NewPrefix()
			t.Logf("tables %s", p) // the server log names a statement's table, never its test
			t.Cleanup(func() { DropPrefix(t, dsn, p) })
			return p
		},
	}
}

// OpenPostgres opens and migrates the store under prefix.
func OpenPostgres(dsn, prefix string, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16) // as Open asks: with 2, the default, most statements log in first
	return migrated(db, pg.Dialect{}, append(opts, sqlstore.WithTablePrefix(prefix))...)
}

func migrated(db *sql.DB, d sqlb.Dialect, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	s, err := sqlstore.Open(db, d, opts...)
	if err == nil {
		err = s.Migrate(context.Background())
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// NewPrefix is a table prefix no other test uses.
func NewPrefix() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "t" + hex.EncodeToString(b[:]) + "_"
}

// DropPrefix drops every table whose name starts with prefix.
func DropPrefix(t testing.TB, dsn, prefix string) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Error(err)
		return
	}
	defer db.Close()
	rows, err := db.Query("SELECT tablename FROM pg_tables WHERE schemaname = current_schema() AND starts_with(tablename, $1)", prefix)
	if err != nil {
		t.Error(err)
		return
	}
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Error(err)
		}
		names = append(names, fmt.Sprintf("%q", n))
	}
	_ = rows.Close()
	for some := range slices.Chunk(names, 100) {
		if _, err := db.Exec("DROP TABLE IF EXISTS " + strings.Join(some, ", ") + " CASCADE"); err != nil {
			t.Error(err)
		}
	}
}
