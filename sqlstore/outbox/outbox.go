package outbox

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sqlstore"
)

// Entry states as stored in the status column. A delivered entry is
// deleted, so there is no sent state.
const (
	statusPending = "pending" // waiting for a relay, or for its backoff to end
	statusDead    = "dead"    // failed WithMaxAttempts times; never relayed again
)

// ErrInvalid is returned for a call given something it cannot use.
var ErrInvalid = sqlstore.ErrInvalid

// nameRE is what a table prefix and a schema may be, as in sqlstore: they
// are written into statements unquoted.
var nameRE = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,30}$`)

// Option configures an Outbox. New returns ErrInvalid for a value it cannot use.
type Option func(*Outbox) error

// WithClock makes the outbox read c instead of the database's clock for
// due times, backoff and lease ends, and drive the relay's poll timer and
// its own lease count with c. It is for tests that move time by hand (a
// clock.Fake); every process that shares the table must then share c.
// Without it the times written and compared are the database's, read in
// the statement (clock_timestamp() on Postgres), so relays whose machine
// clocks differ never take each other's live batches, and the relay's
// timers are the process's.
func WithClock(c clock.Clock) Option {
	return func(o *Outbox) error {
		if c == nil {
			return fmt.Errorf("%w: a nil clock", ErrInvalid)
		}
		o.clk, o.fixed = c, c
		return nil
	}
}

// WithTablePrefix sets the prefix of the outbox table and its ledger
// (default sqlstore.DefaultTablePrefix). Give the store's prefix, so both
// share one ledger and one migration lock.
func WithTablePrefix(p string) Option {
	return func(o *Outbox) error {
		if !nameRE.MatchString(p) {
			return fmt.Errorf("%w: table prefix %q: lower-case letters, digits and _ only", ErrInvalid, p)
		}
		o.prefix = p
		return nil
	}
}

// WithSchema keeps the table in a Postgres schema, which must exist.
func WithSchema(s string) Option {
	return func(o *Outbox) error {
		if !nameRE.MatchString(s) {
			return fmt.Errorf("%w: schema %q: lower-case letters, digits and _ only", ErrInvalid, s)
		}
		o.schema = s
		return nil
	}
}

// IDGenerator returns a new entry ID, 1 to 64 bytes, unique across every
// writer of the table: it is also the key of the run when Write had none.
type IDGenerator func() (string, error)

// DefaultIDGenerator returns "obx_" and 16 random bytes in hex.
func DefaultIDGenerator() (string, error) { return randomID("obx"), nil }

// WithIDGenerator sets how entry IDs are made (UUIDv7, ULID, the app's
// own).
func WithIDGenerator(g IDGenerator) Option {
	return func(o *Outbox) error {
		if g == nil {
			return fmt.Errorf("%w: a nil IDGenerator", ErrInvalid)
		}
		o.ids = g
		return nil
	}
}

// WithLogger sets where relays report what they cannot return to a caller
// (a failed start, a dead entry). The default discards.
func WithLogger(l *slog.Logger) Option {
	return func(o *Outbox) error {
		if l == nil {
			return fmt.Errorf("%w: a nil logger", ErrInvalid)
		}
		o.log = l
		return nil
	}
}

// maxIDLen is the width of the id column.
const maxIDLen = 64

// Outbox is one outbox table. It holds no state of its own: every entry is
// a row.
type Outbox struct {
	db     *sql.DB
	d      sqlb.Dialect
	engine string
	prefix string
	schema string
	ids    IDGenerator
	clk    clock.Clock // the relay's timers and its own lease count
	fixed  clock.Clock // WithClock: read in place of the database's clock
	log    *slog.Logger
}

// New returns the outbox over db, whose SQL dialect is d (Postgres or
// SQLite). It opens nothing and starts nothing; Migrate creates the table.
func New(db *sql.DB, d sqlb.Dialect, opts ...Option) (*Outbox, error) {
	if db == nil {
		return nil, fmt.Errorf("%w: outbox.New needs a *sql.DB", ErrInvalid)
	}
	return build(db, d, opts)
}

// build is New without the pool: ChangeTrigger and InstallScript render
// text only.
func build(db *sql.DB, d sqlb.Dialect, opts []Option) (*Outbox, error) {
	if d == nil {
		return nil, fmt.Errorf("%w: the outbox needs a dialect", ErrInvalid)
	}
	o := &Outbox{db: db, d: d, engine: sqlb.DialectName(d), prefix: sqlstore.DefaultTablePrefix, ids: DefaultIDGenerator,
		clk: clock.Real{}, log: slog.New(slog.DiscardHandler)}
	if o.engine != sqlb.DialectPostgres && o.engine != sqlb.DialectSQLite {
		return nil, fmt.Errorf("%w: dialect %s: the outbox runs on Postgres and SQLite", ErrInvalid, o.engine)
	}
	for _, opt := range opts {
		if err := opt(o); err != nil {
			return nil, err
		}
	}
	if o.schema != "" && o.engine != sqlb.DialectPostgres {
		return nil, fmt.Errorf("%w: WithSchema is for Postgres", ErrInvalid)
	}
	return o, nil
}

// table is the outbox table as a statement writes it: prefixed, and
// schema-qualified under WithSchema.
func (o *Outbox) table() string {
	if o.schema != "" {
		return o.schema + "." + o.prefix + tableStem
	}
	return o.prefix + tableStem
}

// pg reports whether the outbox runs on Postgres.
func (o *Outbox) pg() bool { return o.engine == sqlb.DialectPostgres }

// whole is the ctx a statement of the outbox runs under: on SQLite it is ctx
// without its cancel, since a query cancelled there can leave the pool a
// connection that reads an old snapshot (sqlstore's Store.whole has the
// story).
func (o *Outbox) whole(ctx context.Context) context.Context {
	if o.pg() {
		return ctx
	}
	return context.WithoutCancel(ctx)
}

// sql turns a fixed statement into the engine's text: {t} becomes the
// table and each ? the dialect's placeholder. No statement holds a ? or a
// brace inside a literal.
func (o *Outbox) sql(q string) string {
	q = strings.ReplaceAll(q, "{t}", o.table())
	if !o.pg() {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// newID asks the generator for an entry ID and checks it fits the column.
func (o *Outbox) newID() (string, error) {
	id, err := o.ids()
	if err != nil {
		return "", fmt.Errorf("outbox: generate an entry id: %w", err)
	}
	if id == "" || len(id) > maxIDLen {
		return "", fmt.Errorf("%w: the id generator returned %q; an entry id is 1 to %d bytes", ErrInvalid, id, maxIDLen)
	}
	return id, nil
}

// randomID is prefix, "_" and 16 random bytes in hex: the default entry ID
// and every lease token. crypto/rand.Read never fails on a supported
// platform.
func randomID(prefix string) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}
