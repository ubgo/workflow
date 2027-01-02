// Package memory is a stand-in for the workflow/memory package that keeps its
// runs in SQL: `task test:onsql` builds the tests of the modules above the
// engine with it in place of the real one (go test -overlay), so each suite
// runs on sqlstore as it is, with no test written twice.
package memory

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// EnvDir names the folder the SQLite files go to; the task that sets it
// removes it.
const EnvDir = "WFTEST_ONSQL_DIR"

// prefixFile holds the table prefix of one store on Postgres, which
// TestDropTables drops when the suites have ended.
const prefixFile = "prefix"

// Backend is the SQL backend under the name the tests use.
type Backend struct {
	*sqlstore.Backend
	s *sqlstore.Store
}

// Option configures a Backend.
type Option func(*[]sqlstore.Option)

// WithClock sets the clock.
func WithClock(c clock.Clock) Option {
	return func(o *[]sqlstore.Option) { *o = append(*o, sqlstore.WithClock(c)) }
}

// New opens a store of its own: a SQLite file, or a table prefix on Postgres
// when enginetest.EnvPostgres is set. The tests it runs under give it no place
// to report an error, so it panics.
func New(opts ...Option) *Backend {
	var so []sqlstore.Option
	for _, o := range opts {
		o(&so)
	}
	s, err := open(so)
	if err != nil {
		panic(err)
	}
	return &Backend{s.Backend(), s}
}

// Inline is the store RunInline takes.
func (b *Backend) Inline() journal.InlineStore { return b.s }

// PruneAll prunes the store of every run that may go, whatever its age.
func PruneAll(s journal.InlineStore) error {
	_, err := s.(*sqlstore.Store).Backend().Prune(context.Background(), backend.PruneRequest{Before: time.Now().Add(time.Hour), N: 1000})
	return err
}

// CancelRun cancels a run that no worker has.
func CancelRun(ctx context.Context, s journal.InlineStore, run journal.RunID) error {
	_, err := s.(*sqlstore.Store).Backend().Cancel(ctx, run)
	return err
}

// CloseStore closes the SQLite file of a store Inline gave. On Postgres it does
// nothing, for there the stores share one pool.
func CloseStore(s journal.InlineStore) {
	if os.Getenv(enginetest.EnvPostgres) != "" {
		return
	}
	if err := s.(*sqlstore.Store).DB().Close(); err != nil {
		panic(err)
	}
}

func open(so []sqlstore.Option) (*sqlstore.Store, error) {
	dir, err := os.MkdirTemp(os.Getenv(EnvDir), "runs")
	if err != nil {
		return nil, err
	}
	if os.Getenv(enginetest.EnvPostgres) == "" {
		return enginetest.OpenSQLite(filepath.Join(dir, "runs.db"), so...)
	}
	prefix := enginetest.NewPrefix()
	if err := os.WriteFile(filepath.Join(dir, prefixFile), []byte(prefix), 0o600); err != nil {
		return nil, err
	}
	db, err := pool()
	if err != nil {
		return nil, err
	}
	s, err := sqlstore.Open(db, pg.Dialect{}, append(so, sqlstore.WithTablePrefix(prefix))...)
	if err != nil {
		return nil, err
	}
	return s, s.Migrate(context.Background())
}

// pool is the one pool of this process on Postgres: a suite opens many stores,
// some at once, and closes none, and a server has 100 connections by default.
var pool = sync.OnceValues(func() (*sql.DB, error) {
	db, err := sql.Open("pgx", os.Getenv(enginetest.EnvPostgres))
	if err == nil {
		db.SetMaxOpenConns(30)
		db.SetMaxIdleConns(30)
	}
	return db, err
})
