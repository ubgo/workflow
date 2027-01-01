// Package enginetest opens sqlstore on real databases for tests: SQLite in
// a file of the test's own, and Postgres (WFTEST_PG_DSN) under a table
// prefix of the test's own, whose tables are dropped after.
package enginetest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib" // registers "pgx" too
	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow/sqlstore"
	_ "modernc.org/sqlite" // registers "sqlite"
)

// EnvPostgres names the Postgres the tests run on; unset, they skip it.
const EnvPostgres = "WFTEST_PG_DSN"

// EnvNeedPostgres, when it is set, makes a test fail that would skip since EnvPostgres is
// unset, as on GitHub, where a skip would be read by nobody.
const EnvNeedPostgres = "WFTEST_NEED_PG"

// Engine opens stores on one database engine.
type Engine struct {
	// Name is "sqlite" or "postgres", as the subtests of Each are called.
	Name string
	// Open opens a store at loc: a file path on SQLite, a table prefix on
	// Postgres. The same loc opens the same tables again.
	Open func(t testing.TB, loc string, opts ...sqlstore.Option) *sqlstore.Store
	// Loc is a new place for one test's store; its tables are removed when
	// the test ends.
	Loc func(t testing.TB) string
}

// Engines are SQLite and Postgres. A test that loops over them runs each in a subtest and asks
// Need first, so that the output says when Postgres was left out.
func Engines() []Engine {
	return []Engine{SQLite(), Postgres(os.Getenv(EnvPostgres))}
}

// Need skips the test when the engine is Postgres and EnvPostgres names none.
func (e Engine) Need(t testing.TB) {
	t.Helper()
	if e.Name == "postgres" {
		PostgresDSN(t)
	}
}

// Each runs fn on every engine of Engines, in a subtest of the engine's name. Without a
// Postgres its subtest is there and skips.
func Each(t *testing.T, fn func(t *testing.T, e Engine)) {
	t.Helper()
	for _, e := range Engines() {
		t.Run(e.Name, func(t *testing.T) {
			e.Need(t)
			fn(t, e)
		})
	}
}

// PostgresOnly is the Postgres of EnvPostgres, for a test of what SQLite has
// not. It skips the test when there is none.
func PostgresOnly(t testing.TB) Engine {
	t.Helper()
	return Postgres(PostgresDSN(t))
}

// PostgresDSN is the value of EnvPostgres. It skips the test when that is unset, or fails it
// with EnvNeedPostgres.
func PostgresDSN(t testing.TB) string {
	t.Helper()
	dsn := os.Getenv(EnvPostgres)
	if dsn == "" && os.Getenv(EnvNeedPostgres) != "" {
		t.Fatal(EnvNeedPostgres + " is set, and " + EnvPostgres + " is not")
	}
	if dsn == "" {
		t.Skip("needs Postgres (" + EnvPostgres + ")")
	}
	return dsn
}

// Table is the name of a store's table for a raw statement: its stem ("runs") at
// loc, where the store was opened.
func (e Engine) Table(loc, stem string) string {
	if e.Name == "postgres" {
		return loc + stem
	}
	return sqlstore.DefaultTablePrefix + stem
}

// Dialect is the engine's dialect, for a sqlstore.Open or an outbox.New of the
// test's own.
func (e Engine) Dialect() sqlb.Dialect {
	if e.Name == "postgres" {
		return pg.Dialect{}
	}
	return sqlite.Dialect{}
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
	db, err := openPool(dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16) // as Open asks: with 2, the default, most statements log in first
	return migrated(db, pg.Dialect{}, append(opts, sqlstore.WithTablePrefix(prefix))...)
}

// PostgresPerRow is a pool of the test database whose plans read a subquery of an
// UPDATE once for each row, where Postgres has the choice: the other ways are off.
func PostgresPerRow(t testing.TB) *sql.DB {
	t.Helper()
	cfg, err := pgx.ParseConfig(PostgresDSN(t))
	if err != nil {
		t.Fatal("the test database's address cannot be read") // the error may hold it
	}
	for _, way := range []string{"hashjoin", "mergejoin", "hashagg", "sort", "material"} {
		cfg.RuntimeParams["enable_"+way] = "off"
	}
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// openPool opens a pool whose deadlocks are counted (Deadlocks). A dsn may also
// name a config a test registered with the driver (stdlib.RegisterConnConfig), as
// those that cut the link do: that one is taken as it is, and not counted.
func openPool(dsn string) (*sql.DB, error) {
	if strings.HasPrefix(dsn, "registeredConnConfig") {
		return sql.Open("pgx", dsn)
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.Tracer = deadlockTracer{}
	return stdlib.OpenDB(*cfg), nil
}

// deadlocks counts the statements Postgres refused with deadlock_detected.
var deadlocks atomic.Int64

// Deadlocks is how many statements of the stores opened here Postgres has
// aborted so far to break a deadlock. The store runs such a write again, so
// nothing else shows it. A statement is counted before its caller has the error.
func Deadlocks() int64 { return deadlocks.Load() }

type deadlockTracer struct{}

func (deadlockTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (deadlockTracer) TraceQueryEnd(_ context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	var pe *pgconn.PgError
	if errors.As(d.Err, &pe) && pe.Code == deadlockDetected {
		deadlocks.Add(1)
	}
}

const deadlockDetected = "40P01" // SQLSTATE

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
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		t.Error(err)
	}
	for some := range slices.Chunk(names, 100) {
		if _, err := db.Exec("DROP TABLE IF EXISTS " + strings.Join(some, ", ") + " CASCADE"); err != nil {
			t.Error(err)
		}
	}
}
