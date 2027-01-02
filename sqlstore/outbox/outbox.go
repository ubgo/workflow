package outbox

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log/slog"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// The states of an entry. One that is done is deleted, so it has none.
const (
	statusPending = "pending" // a relay will start it, once it is due
	statusDead    = "dead"    // it failed WithMaxAttempts times: only Requeue brings it back
)

// ErrInvalid is returned for a call, an option or a trigger that the outbox cannot
// use; the text says why. It is sqlstore.ErrInvalid.
var ErrInvalid = sqlstore.ErrInvalid

// Option is an option of New. The ones about the table (WithTablePrefix, WithSchema)
// are for ChangeTrigger and InstallScript too.
type Option func(*Outbox) error

// WithClock makes the outbox and its relays take the time from c, in place of the
// database and of the process. It is for tests that move the time by hand
// (clock.Fake). Every process that shares the table must then share c. A
// trigger (ChangeTrigger) does not see c: its entries are due at the time of the database,
// so a relay takes them once c is past it.
func WithClock(c clock.Clock) Option {
	return func(o *Outbox) error {
		if c == nil {
			return fmt.Errorf("%w: a nil clock", ErrInvalid)
		}
		o.clk, o.fixed = c, c
		return nil
	}
}

// WithTablePrefix sets how the names of the table and of its ledger of migrations
// begin (default sqlstore.DefaultTablePrefix). Beside a store in the same database,
// give the store's own prefix. Of two prefixes the rule of sqlstore.WithTablePrefix holds.
// Lower-case letters, digits and _, at most 31.
func WithTablePrefix(p string) Option {
	return func(o *Outbox) error {
		o.base.Prefix = p
		return dbx.CheckName(ErrInvalid, "table prefix", p)
	}
}

// WithSchema keeps the table in this Postgres schema, which must exist. SQLite has
// none, so New refuses it there.
func WithSchema(s string) Option {
	return func(o *Outbox) error {
		o.base.Schema = s
		return dbx.CheckName(ErrInvalid, "schema", s)
	}
}

// IDGenerator returns a new entry ID of 1 to 64 bytes. No two may ever be the same, also
// not in two outboxes whose relays start runs on one engine: the ID names the entry, its
// run has an ID made from it, and it is the run's key when Write was given none. When two
// services count 1, 2, 3, the relay finds the run of the other one's entry 1, takes it for
// its own, and the second start is lost without a word.
type IDGenerator func() (string, error)

// DefaultIDGenerator returns "obx_" and 16 random bytes in hex.
func DefaultIDGenerator() (string, error) { return randomID("obx"), nil }

// WithIDGenerator sets how entry IDs are made: UUIDv7, ULID or the app's own.
func WithIDGenerator(g IDGenerator) Option {
	return func(o *Outbox) error {
		if g == nil {
			return fmt.Errorf("%w: a nil IDGenerator", ErrInvalid)
		}
		o.ids = g
		return nil
	}
}

// WithLogger sets where the relays log what no call returns: a failed start, a dead
// entry, an entry that started no run. Without it they go to slog.Default, as that is
// when New is called. nil discards them.
func WithLogger(l *slog.Logger) Option {
	return func(o *Outbox) error {
		if l == nil {
			l = slog.New(slog.DiscardHandler)
		}
		o.log = l
		return nil
	}
}

// maxIDLen is the width of the id column.
const maxIDLen = 64

// Outbox is one outbox table: Write puts entries in it, and a relay (NewRelay) takes
// them out. Every entry is a row, so any number of Outbox values in any number of
// processes may use one table.
type Outbox struct {
	db    *sql.DB
	base  dbx.DB // the engine, and how the table is named
	ids   IDGenerator
	clk   clock.Clock // the relay's timers and its own lease count
	fixed clock.Clock // WithClock: read in place of the database's clock
	log   *slog.Logger
}

// New returns the outbox in db, whose SQL dialect is d: pg.Dialect{} or
// sqlite.Dialect{}. db is the database of the app's own writes. New reads nothing and
// starts nothing; Migrate creates the table. A dialect or an option it cannot use is
// ErrInvalid.
func New(db *sql.DB, d sqlb.Dialect, opts ...Option) (*Outbox, error) {
	if db == nil {
		return nil, fmt.Errorf("%w: outbox.New needs a *sql.DB", ErrInvalid)
	}
	return build(db, d, opts)
}

// build is New without a database, for ChangeTrigger and InstallScript, which only
// write text.
func build(db *sql.DB, d sqlb.Dialect, opts []Option) (*Outbox, error) {
	if d == nil {
		return nil, fmt.Errorf("%w: the outbox needs a dialect", ErrInvalid)
	}
	engine := sqlb.DialectName(d)
	if engine != sqlb.DialectPostgres && engine != sqlb.DialectSQLite {
		return nil, fmt.Errorf("%w: dialect %s: the outbox runs on Postgres and SQLite", ErrInvalid, engine)
	}
	o := &Outbox{
		db:   db,
		base: dbx.DB{Prefix: sqlstore.DefaultTablePrefix}, // WithTablePrefix and WithSchema change it
		ids:  DefaultIDGenerator,
		clk:  clock.Real{},
		log:  slog.Default(),
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(o); err != nil {
			return nil, err
		}
	}
	if o.base.Schema != "" && engine != sqlb.DialectPostgres {
		return nil, fmt.Errorf("%w: WithSchema is for Postgres", ErrInvalid)
	}
	o.log = hostkit.KeptLog(o.log)
	o.base = dbx.New(d, o.base.Schema, o.base.Prefix, tableStem)
	return o, nil
}

// newID asks the generator for an entry ID, and refuses one the column cannot hold.
func (o *Outbox) newID() (string, error) {
	id, err := o.ids()
	if err != nil {
		return "", fmt.Errorf("outbox: generate an entry id: %w", err)
	}
	if id == "" || len(id) > maxIDLen {
		return "", fmt.Errorf("%w: the id generator returned %q; an entry id is 1 to %d bytes", ErrInvalid, id, maxIDLen)
	}
	if err := hostkit.CheckText("an entry id", id); err != nil {
		return "", fmt.Errorf("%w: the id generator: %w", ErrInvalid, err)
	}
	return id, nil
}

// randomID is prefix, "_" and 16 random bytes in hex.
func randomID(prefix string) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}
