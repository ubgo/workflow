package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/ubgo/workflow/clock"
)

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
