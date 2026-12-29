package sqlrecorder

import (
	"database/sql"
	"fmt"
	"regexp"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// Store is a recorder.Store in a SQL database.
type Store struct {
	db           *sql.DB
	d            Dialect
	prefix       string
	retries      int
	archiveTable bool
}

// Option sets up a Store.
type Option func(*Store)

// DefaultPrefix starts every table name.
const DefaultPrefix = "recorder_"

// DefaultRetries is how often a write is tried again after it failed.
const DefaultRetries = 3

// WithPrefix sets the table and index name prefix: lower-case letters,
// digits and underscores. For another Postgres schema, open the database with
// its search_path.
func WithPrefix(p string) Option { return func(s *Store) { s.prefix = p } }

// WithRetries is how often a write is tried again after it failed (two
// writers that both created one run, a lock lost to another writer, a dropped
// connection), after a short random pause; 0: none.
func WithRetries(n int) Option { return func(s *Store) { s.retries = n } }

// WithArchiveTable moves each run a retention deletes, with its calls, to
// the archive table in the same transaction that deletes it: exactly once,
// in the same database. Archived reads it back. A Retention.Archive set
// beside it is still called first, at least once.
func WithArchiveTable() Option { return func(s *Store) { s.archiveTable = true } }

var prefixRE = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// New makes a store over db. It touches nothing until a call: run Migrate
// once to create the tables.
func New(db *sql.DB, d Dialect, opts ...Option) (*Store, error) {
	if db == nil || d.name == "" {
		return nil, fmt.Errorf("%w: sqlrecorder: a store needs a database and a dialect", workflow.ErrMisuse)
	}
	s := &Store{db: db, d: d, prefix: DefaultPrefix, retries: DefaultRetries}
	for _, o := range opts {
		o(s)
	}
	if !prefixRE.MatchString(s.prefix) {
		return nil, fmt.Errorf("%w: sqlrecorder: table prefix %q", workflow.ErrMisuse, s.prefix)
	}
	if s.retries < 0 {
		return nil, fmt.Errorf("%w: sqlrecorder: retries %d", workflow.ErrMisuse, s.retries)
	}
	return s, nil
}

// table is a table's full name.
func (s *Store) table(name string) string { return s.prefix + name }

var _ recorder.Store = (*Store)(nil)
