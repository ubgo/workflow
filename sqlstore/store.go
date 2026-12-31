package sqlstore

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// DefaultTablePrefix starts the name of every table and index of the store.
// v0.2's sqlstore used wf_; this one uses its own prefix, so both live in
// one database without sharing a table.
const DefaultTablePrefix = "flow_"

// ErrInvalid is returned for an Open or a call given something it cannot use.
var ErrInvalid = errors.New("sqlstore: invalid")

// Store keeps runs in SQL tables. Its journal methods (Snapshot, Put,
// Reset, Deliver, Input, View, Begin, Settle) are journal.Store's rules
// over those tables.
type Store struct {
	rules *journal.Store // the rules of a run, over tbl

	db     *sql.DB
	d      sqlb.Dialect
	engine string // sqlb.DialectName of the dialect
	prefix string
	schema string
	tables *strings.Replacer // the "{stem}" of a statement to its table's name (sql)
	clock  *dbClock
	tbl    *table
	gate   *gate // how many transactions are at the database at once
	// listener hears the wake channel (Backend.Listen); notify sends on it
	// at the commit of a write that made a run due or ended one.
	listener Listener
	notify   bool
	// listening counts the running Listens that hold a connection of db.
	listening atomic.Int64
	// nodeRows is how long a node row is kept after its node's last claim
	// or renewal (WithNodeRows).
	nodeRows time.Duration
	// log hears what the store passes over without failing a call: a
	// claimed row it cannot read (WithLogger; discarded by default).
	log *slog.Logger
}

// nameRE is what a table prefix and a schema may be: they are written into
// statements, so nothing that needs quoting is accepted.
var nameRE = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,30}$`)

// Open returns the store over db, whose SQL dialect is d (pg.Dialect{} or
// sqlite.Dialect{}). It reads nothing: Migrate creates the tables.
//
// On Postgres give db a limit of at least a few connections, and as many idle
// ones as that limit (SetMaxOpenConns, SetMaxIdleConns): a quarter of the
// limit, two at least, is kept for claims and lease renewals, and database/sql keeps only two
// idle connections by default, so a busy worker would log in anew for most of
// its statements, its renewals included.
//
// A SQLite database should be opened with a busy timeout and in WAL mode
// (modernc.org/sqlite: "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)").
// With modernc.org/sqlite use v1.46.1 or later. Before it, a COMMIT refused
// because a reader outlasted busy_timeout (in any journal mode but WAL)
// leaves its connection inside the transaction, and the database locked.
// The package documentation has the rest, under "Drivers".
func Open(db *sql.DB, d sqlb.Dialect, opts ...Option) (*Store, error) {
	if db == nil || d == nil {
		return nil, fmt.Errorf("%w: Open needs a *sql.DB and a dialect", ErrInvalid)
	}
	engine := sqlb.DialectName(d)
	if engine != sqlb.DialectPostgres && engine != sqlb.DialectSQLite {
		return nil, fmt.Errorf("%w: dialect %s: sqlstore runs on Postgres and SQLite", ErrInvalid, engine)
	}
	c := config{prefix: DefaultTablePrefix, nodeRows: defaultNodeRows}
	for _, o := range opts {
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
	s := &Store{db: db, d: d, engine: engine, prefix: c.prefix, schema: c.schema,
		listener: c.listener, notify: engine == sqlb.DialectPostgres && !c.noNotify, log: c.log, nodeRows: c.nodeRows}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	s.gate = &gate{bounds: oneWrite}
	if s.pg() {
		s.gate.bounds = func() (work, all int) { return poolBounds(db.Stats().MaxOpenConnections, int(s.listening.Load())) }
	}
	s.tables = s.tableNames()
	s.clock = newDBClock(db, engine)
	s.clock.fixed = c.clock
	s.tbl = &table{s: s}
	s.rules = journal.NewStore(s.tbl, journal.StoreOptions{Now: s.clock.now})
	return s, nil
}

// DB is the database the store was opened on.
func (s *Store) DB() *sql.DB { return s.db }

// WakeChannel is the Postgres notification channel the store sends on when
// a write made a run due or ended one: one per schema and table prefix.
func (s *Store) WakeChannel() string {
	if s.schema != "" {
		return s.schema + "_" + s.prefix + "wake"
	}
	return s.prefix + "wake"
}

// pg reports whether the store runs on Postgres.
func (s *Store) pg() bool { return s.engine == sqlb.DialectPostgres }

// builder builds this store's table declarations.
func (s *Store) builder() decl.Builder {
	return decl.Builder{Engine: s.engine, Schema: s.schema, Prefix: s.prefix}
}
