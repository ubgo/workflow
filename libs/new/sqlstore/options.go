package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// Option is an option of Open.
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

// Listener hears a Postgres notification channel: Listen calls wake for each
// notification until ctx ends. pgnotify.Notifier is one.
type Listener interface {
	// Listen calls wake for each notification on channel, and returns when ctx ends
	// or the connection is lost; the store then calls it again.
	Listen(ctx context.Context, channel string, wake func()) error
}

// PoolListener is a Listener that holds a connection of the pool it names while it
// listens. When that is the store's own pool, the store does not count on that
// connection, so the ones it keeps for lease renewals stay free.
type PoolListener interface {
	Listener
	// Pool is the pool whose connection it holds.
	Pool() *sql.DB
}

// WithListener lets the workers of this process hear at once that another process made
// work due, and Result that a run ended there, in place of waiting for the next poll.
// Each notification makes every Result that waits here read its run once: leave it out
// of a process where hundreds wait. Postgres only.
func WithListener(l Listener) Option {
	return func(c *config) error {
		if l == nil {
			return fmt.Errorf("%w: a nil Listener", ErrInvalid)
		}
		c.listener = l
		return nil
	}
}

// WithoutNotify stops the store from notifying WakeChannel when a write made a run due
// or ended one. Workers of other processes then find such runs at their next poll.
// SQLite never notifies.
func WithoutNotify() Option {
	return func(c *config) error {
		c.noNotify = true
		return nil
	}
}

// WithClock makes the store take the time from c in place of the database. It is for
// tests that move the time by hand (clock.Fake), and the engine then takes the same
// clock (engine.Clock). Every process that shares the tables must share c too.
func WithClock(c clock.Clock) Option {
	return func(cf *config) error {
		if c == nil {
			return fmt.Errorf("%w: a nil clock", ErrInvalid)
		}
		cf.clock = c
		return nil
	}
}

// WithLogger sets where the store logs what it passes over and no call returns: above
// all the row of a run, a schedule or a worker that it cannot read. Without it they go to
// slog.Default, as that is when Open is called. nil discards them.
func WithLogger(l *slog.Logger) Option {
	return func(c *config) error {
		if l == nil {
			l = slog.New(slog.DiscardHandler)
		}
		c.log = l
		return nil
	}
}

// defaultNodeRows is WithNodeRows when it is not given.
const defaultNodeRows = 24 * time.Hour

// WithNodeRows sets for how long a flow remembers a worker process it does not see any
// more (default 24 hours, at least four times the flow's LiveWithin). A process has a
// new node id at each start and none says that it stops, so without an end every restart
// would leave a row that each claim of the flow reads.
func WithNodeRows(d time.Duration) Option {
	return func(c *config) error {
		if d <= 0 {
			return fmt.Errorf("%w: a node-rows window of %s", ErrInvalid, d)
		}
		c.nodeRows = d
		return nil
	}
}

// WithTablePrefix sets how the name of every table and index begins (default
// DefaultTablePrefix). Two prefixes in one database are two stores, each with an engine and
// workers of its own, such as one for the runs that you keep for longer (engine.Retention).
// Both may be on one *sql.DB, and one transaction may start a run in each. Each counts that
// whole pool as its own, and keeps a quarter of it free for its lease renewals without a look
// at what the other holds, its listener included: when both are busy, give each a pool. They
// must differ in more than a _, as app1_ and app_1_ do not, and neither may be the other one
// and the beginning of a table's name, as app_run_ is beside app_: Migrate refuses the second
// of such stores and changes nothing of the first. Lower-case letters, digits and _, at most
// 31.
func WithTablePrefix(p string) Option {
	return func(c *config) error {
		c.prefix = p
		return dbx.CheckName(ErrInvalid, "table prefix", p)
	}
}

// WithSchema keeps the tables in this Postgres schema, which must exist. SQLite has none,
// so Open refuses it there.
func WithSchema(s string) Option {
	return func(c *config) error {
		c.schema = s
		return dbx.CheckName(ErrInvalid, "schema", s)
	}
}
