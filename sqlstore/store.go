package sqlstore

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// DefaultTablePrefix starts the name of every table and index of the store.
const DefaultTablePrefix = "flow_"

// ErrInvalid is returned by Open and by any later call for an option or an argument
// that the store cannot use; the text says why.
var ErrInvalid = errors.New("sqlstore: invalid")

// Store keeps runs in the tables of one database. An engine takes Store.Backend.
// workflow.RunInline takes the Store itself: Snapshot, Put, Begin, Settle and the other
// journal methods are for it.
type Store struct {
	rules *journal.Store // what a call does to a run; it reads and writes rows through tbl

	db    *sql.DB
	base  dbx.DB // the engine, and how the tables are named
	clock *dbClock
	tbl   *table
	gate  *gate // how many transactions are at the database at once
	// listener hears the wake channel (Backend.Listen). notify: send on it at
	// the commit of a write that made a run due or ended one.
	listener Listener
	notify   bool
	// listening counts the running Listens that hold a connection of db.
	listening atomic.Int64
	nodeRows  time.Duration // WithNodeRows
	log       *slog.Logger  // WithLogger
	unread    unreadRows
}

// Open returns the store in db, whose SQL dialect is d: pg.Dialect{} or
// sqlite.Dialect{}. It reads nothing; Migrate creates the tables. A dialect or an
// option it cannot use is ErrInvalid.
//
// On Postgres let db have several connections and keep them all idle: give
// SetMaxIdleConns the number of SetMaxOpenConns. A quarter of them, two at least, is
// kept for claims and lease renewals. database/sql keeps only two idle by default, so a
// busy worker would log in again for most statements.
//
// Open a SQLite file with a busy timeout and in WAL mode (modernc.org/sqlite:
// "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)"), and with synchronous at
// FULL, the default of that driver: with NORMAL a power cut may take back the last
// writes, and a run started again gets new keys. Which versions of that
// driver are safe is in the package documentation, under "Drivers".
func Open(db *sql.DB, d sqlb.Dialect, opts ...Option) (*Store, error) {
	if db == nil || d == nil {
		return nil, fmt.Errorf("%w: Open needs a *sql.DB and a dialect", ErrInvalid)
	}
	engine := sqlb.DialectName(d)
	if engine != sqlb.DialectPostgres && engine != sqlb.DialectSQLite {
		return nil, fmt.Errorf("%w: dialect %s: sqlstore runs on Postgres and SQLite", ErrInvalid, engine)
	}
	c := config{prefix: DefaultTablePrefix, nodeRows: defaultNodeRows, log: slog.Default()}
	for _, o := range opts {
		if o == nil {
			continue
		}
		if err := o(&c); err != nil {
			return nil, err
		}
	}
	if c.schema != "" && engine != sqlb.DialectPostgres {
		return nil, fmt.Errorf("%w: WithSchema is for Postgres", ErrInvalid)
	}
	if c.listener != nil && engine != sqlb.DialectPostgres {
		return nil, fmt.Errorf("%w: WithListener is for Postgres", ErrInvalid)
	}
	s := &Store{
		db:       db,
		base:     dbx.New(d, c.schema, c.prefix, stems...),
		listener: c.listener,
		notify:   engine == sqlb.DialectPostgres && !c.noNotify,
		log:      hostkit.KeptLog(c.log),
		nodeRows: c.nodeRows,
	}
	s.gate = &gate{bounds: oneWrite, rest: &rest{now: time.Now}}
	if s.pg() {
		s.gate.rest = nil
		s.gate.bounds = func() (work, all int) { return poolBounds(db.Stats().MaxOpenConnections, int(s.listening.Load())) }
	}
	s.clock = &dbClock{db: db, query: "SELECT " + s.base.NowMicros(), fixed: c.clock}
	s.tbl = &table{s: s}
	s.rules = journal.NewStore(s.tbl, journal.StoreOptions{Now: s.clock.now})
	return s, nil
}

// DB is the database the store was opened on.
func (s *Store) DB() *sql.DB { return s.db }

// WakeChannel is the Postgres channel the store notifies when a write made a run due or
// ended one. It is made of the schema and the table prefix. Two stores may share one, such
// as the prefix eu_flow_ in the schema shop and flow_ in shop_eu: each then wakes the
// workers of the other too, which find nothing. A name too long for Postgres is cut, and
// ends in a hash of the whole.
func (s *Store) WakeChannel() string {
	name := s.base.Prefix + "wake"
	if s.base.Schema != "" {
		name = s.base.Schema + "_" + name
	}
	return dbx.Fit(name, dbx.MaxName)
}

// pg reports whether the store runs on Postgres.
func (s *Store) pg() bool { return s.base.PG() }
