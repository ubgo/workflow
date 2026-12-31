package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/clock"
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

// Option configures Open, which returns ErrInvalid for a value it cannot use.
type Option func(*config) error

type config struct {
	prefix   string
	schema   string
	clock    clock.Clock
	listener Listener
	noNotify bool
	log      *slog.Logger
	nodeRows time.Duration
}

// Listener hears a Postgres notification channel and calls wake for each
// notification until ctx ends; pgnotify.Notifier is one. It is how a
// worker hears that another process made work due.
type Listener interface {
	Listen(ctx context.Context, channel string, wake func()) error
}

// PoolListener is an optional interface of a Listener that holds a connection
// of a *sql.DB while it listens. When that is the store's own, the store
// counts the connection as taken, so its reserve for lease renewals stays
// whole.
type PoolListener interface {
	Listener
	Pool() *sql.DB
}

// WithListener has the backend listen on the store's wake channel with l,
// so its workers pick up work another process made due, and Result returns
// for a run another process ended, at once instead of at their next poll
// (backend.CapNotify). The engine listens while it has a running worker. Each
// notice makes every Result waiting in this process read its run once: with
// hundreds waiting and many runs ending, leave the listener out of that process.
// Postgres only.
func WithListener(l Listener) Option {
	return func(c *config) error {
		if l == nil {
			return fmt.Errorf("%w: a nil Listener", ErrInvalid)
		}
		c.listener = l
		return nil
	}
}

// WithoutNotify stops the store from sending a notification at the commit
// of a write that made a run due or ended one. On Postgres it sends one by default, so
// a process with workers and a listener hears a start, a signal or an end
// made by any process; SQLite never sends.
func WithoutNotify() Option {
	return func(c *config) error {
		c.noNotify = true
		return nil
	}
}

// WithClock makes the store read c instead of the database's clock. It is
// for tests that move time by hand (a clock.Fake); every process that
// shares the database must then share c.
func WithClock(c clock.Clock) Option {
	return func(cf *config) error {
		if c == nil {
			return fmt.Errorf("%w: a nil clock", ErrInvalid)
		}
		cf.clock = c
		return nil
	}
}

// WithLogger sets where the store logs what it passes over without failing
// a call: a claimed row whose saved state does not decode.
// Nothing is logged by default.
func WithLogger(l *slog.Logger) Option {
	return func(c *config) error {
		if l == nil {
			return fmt.Errorf("%w: a nil logger", ErrInvalid)
		}
		c.log = l
		return nil
	}
}

// defaultNodeRows is how long a node row is kept after its node was last
// seen, by default.
const defaultNodeRows = 24 * time.Hour

// WithNodeRows sets how long a flow keeps the row of a node it has not seen
// (default 24 hours; never less than four times the flow's
// LiveWithin). A worker process has a new node id at each start, and no call
// tells the backend that a node stopped, so without this every restart
// would add rows that each claim of the flow reads. A node's row is
// forgotten when another node first serves the flow after the window.
func WithNodeRows(d time.Duration) Option {
	return func(c *config) error {
		if d <= 0 {
			return fmt.Errorf("%w: a node-rows window of %s", ErrInvalid, d)
		}
		c.nodeRows = d
		return nil
	}
}

// nameRE is what a table prefix and a schema may be: they are written into
// statements, so nothing that needs quoting is accepted.
var nameRE = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,30}$`)

// WithTablePrefix sets the prefix of every table and index name (default
// DefaultTablePrefix): two prefixes in one database are two stores.
func WithTablePrefix(p string) Option {
	return func(c *config) error {
		if !nameRE.MatchString(p) {
			return fmt.Errorf("%w: table prefix %q: lower-case letters, digits and _ only", ErrInvalid, p)
		}
		c.prefix = p
		return nil
	}
}

// WithSchema keeps the tables in a Postgres schema, which must exist.
func WithSchema(s string) Option {
	return func(c *config) error {
		if !nameRE.MatchString(s) {
			return fmt.Errorf("%w: schema %q: lower-case letters, digits and _ only", ErrInvalid, s)
		}
		c.schema = s
		return nil
	}
}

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
	s.clock = newDBClock(db, engine)
	s.clock.fixed = c.clock
	s.tbl = &table{s: s}
	s.rules = journal.NewStore(s.tbl, journal.StoreOptions{Now: s.clock.now})
	return s, nil
}

// whole is the ctx a statement of the store runs under: ctx on Postgres, and
// on SQLite ctx without its cancel, so a statement always runs to its end.
//
// modernc.org/sqlite before v1.41.0 drops the rows of a query whose ctx ends
// just after its first row without closing them. The pool then hands out a
// connection that still reads an old snapshot of the file: reads on it are
// stale, so a pass started again without the results saved since and made its
// calls again, and every write on it fails with SQLITE_BUSY_SNAPSHOT. A
// statement here is short, and a ctx that has ended still stops a transaction
// before it begins (once, read). TestNoStatementIsCancelledOnSQLite reads the
// code for a statement that is given another ctx.
func (s *Store) whole(ctx context.Context) context.Context {
	if s.pg() {
		return ctx
	}
	return context.WithoutCancel(ctx)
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

// name is the table of stem as a statement writes it: prefixed, and
// schema-qualified under WithSchema.
func (s *Store) name(stem string) string {
	if s.schema != "" {
		return s.schema + "." + s.prefix + stem
	}
	return s.prefix + stem
}
