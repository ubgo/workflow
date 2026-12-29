package sqlrecorder

import (
	"database/sql"
	"fmt"
	"regexp"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// Store is a recorder.Store in a SQL database.
type Store struct {
	db           *sql.DB
	d            Dialect
	prefix       string
	retries      int
	timeout      time.Duration
	archiveTable bool
}

// Option sets up a Store.
type Option func(*Store)

// DefaultPrefix starts every table name.
const DefaultPrefix = "recorder_"

// DefaultRetries is how often a write is tried again after it failed.
const DefaultRetries = 3

// DefaultWriteTimeout ends a write that makes no progress.
const DefaultWriteTimeout = 30 * time.Second

// WithPrefix sets the table and index name prefix: lower-case letters,
// digits and underscores. For another Postgres schema, open the database with
// its search_path.
func WithPrefix(p string) Option { return func(s *Store) { s.prefix = p } }

// WithRetries is how often a write is tried again after it failed (two
// writers that both created one run, a lock lost to another writer, a dropped
// connection), after a short random pause; 0: none.
func WithRetries(n int) Option { return func(s *Store) { s.retries = n } }

// WithWriteTimeout ends a write that made no progress for d (a dead
// connection, a lock somebody keeps, no free connection in the pool) with an
// error that matches context.DeadlineExceeded, whatever ctx it was called
// with; 0: never. The Recorder writes with a ctx that a shutdown does not
// end, so this is what bounds one write there. It holds for PutRun, PutCalls
// and each transaction of Prune, retries included; each call written and
// each run pruned counts as progress, so a long write that works goes on.
// Deleting a batch of orphan calls is one step: on a slow database, set a
// smaller Retention.Batch or a longer timeout. A SQLite driver may wait out
// the database's busy timeout before it looks at a ctx, so keep that one
// short too. Reads and Migrate end with
// the ctx they are called with.
func WithWriteTimeout(d time.Duration) Option { return func(s *Store) { s.timeout = d } }

// WithArchiveTable moves each run a retention deletes, with its calls, to
// the archive table in the same transaction that deletes it: exactly once,
// in the same database. Archived reads it back. A run whose late notice made
// a new row after that is merged with its archived copy when it is pruned
// again, so a full copy stays full. A Retention.Archive set
// beside it is still called first, at least once.
func WithArchiveTable() Option { return func(s *Store) { s.archiveTable = true } }

var prefixRE = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// New makes a store over db. It touches nothing until a call: run Migrate
// once to create the tables.
func New(db *sql.DB, d Dialect, opts ...Option) (*Store, error) {
	if db == nil || d.name == "" {
		return nil, fmt.Errorf("%w: sqlrecorder: a store needs a database and a dialect", workflow.ErrMisuse)
	}
	s := &Store{db: db, d: d, prefix: DefaultPrefix, retries: DefaultRetries, timeout: DefaultWriteTimeout}
	for _, o := range opts {
		o(s)
	}
	if !prefixRE.MatchString(s.prefix) {
		return nil, fmt.Errorf("%w: sqlrecorder: table prefix %q", workflow.ErrMisuse, s.prefix)
	}
	if s.retries < 0 {
		return nil, fmt.Errorf("%w: sqlrecorder: retries %d", workflow.ErrMisuse, s.retries)
	}
	if s.timeout < 0 {
		return nil, fmt.Errorf("%w: sqlrecorder: write timeout %s", workflow.ErrMisuse, s.timeout)
	}
	return s, nil
}

// table is a table's full name.
func (s *Store) table(name string) string { return s.prefix + name }

var _ recorder.Store = (*Store)(nil)
