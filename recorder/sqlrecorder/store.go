package sqlrecorder

import (
	"database/sql"
	"fmt"
	"regexp"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// Store is a recorder.Store in a SQL database.
type Store struct {
	pool         *dbconn.Pool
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

// DefaultWriteTimeout ends a write.
const DefaultWriteTimeout = 30 * time.Second

// WithPrefix sets the table and index name prefix: lower-case letters,
// digits and underscores, at most 31. For another Postgres schema, open the database with
// its search_path.
func WithPrefix(p string) Option { return func(s *Store) { s.prefix = p } }

// WithRetries is how often a write starts again after it failed (two writers
// that both created one run, a dropped connection), after a short random
// pause; 0: never. A write that only lost a lock to another starts again
// until the write timeout, and that is not counted.
func WithRetries(n int) Option { return func(s *Store) { s.retries = n } }

// WithWriteTimeout ends a write after d, retries included, with an error that
// matches context.DeadlineExceeded, whatever ctx it was called with and
// whatever holds it up: a lock somebody keeps, a dead connection, no free
// connection in the pool; 0: never. The Recorder writes with a ctx that a
// shutdown does not end, so this is what bounds one write there. One write is
// a PutRun, a PutCalls, or one transaction of a Prune. Nothing of a write that ended
// waits on in the database for longer than a second or two, or 10 s behind a
// network that died without closing the connection, and d when it died while 1 MiB
// or more was sent at once. Reads, a Prune's search for its runs too, and Migrate
// end with the ctx they are called with.
//
// Prune deletes a run in one transaction, and reads it in one for a
// Retention.Archive. A run too big for that stays, and each Prune tries it again
// and names it in its error, until d is raised here. The other runs are pruned.
// With WithArchiveTable, and no Retention.Archive, a run of any size is pruned.
func WithWriteTimeout(d time.Duration) Option { return func(s *Store) { s.timeout = d } }

// WithArchiveTable moves each run a retention deletes, with its calls, to
// tables of the same database: archive and archive_calls. Archived reads it
// back. A run whose late notice made a new row after that is merged with its
// archived copy when it is pruned again, so a full copy stays full. A
// Retention.Archive set beside it is still called first, at least once.
//
// A big run is copied in parts of about 1 MiB or 5000 calls, each a transaction
// with a write timeout of its own. The last one takes the run out of the history
// and shows it in the archive: until then Run gives it whole and Archived does not
// know it, and after it the other way round, also when the process dies in between.
// The next Prune goes on from there.
func WithArchiveTable() Option { return func(s *Store) { s.archiveTable = true } }

// prefixRE bounds the prefix too: Postgres cuts a name off after 63 bytes without a word, and
// two tables whose names are cut to the same would be one.
var prefixRE = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,30}$`)

// New makes a store over db. It touches nothing until a call: run Migrate
// once to create the tables.
func New(db *sql.DB, d Dialect, opts ...Option) (*Store, error) {
	if db == nil || d.name == "" {
		return nil, fmt.Errorf("%w: sqlrecorder: a store needs a database and a dialect", workflow.ErrMisuse)
	}
	s := &Store{d: d, prefix: DefaultPrefix, retries: DefaultRetries, timeout: DefaultWriteTimeout}
	for _, o := range opts {
		if o != nil {
			o(s)
		}
	}
	if !prefixRE.MatchString(s.prefix) {
		return nil, fmt.Errorf("%w: sqlrecorder: table prefix %q: lower-case letters, digits and _, at most 31", workflow.ErrMisuse, s.prefix)
	}
	if s.retries < 0 {
		return nil, fmt.Errorf("%w: sqlrecorder: retries %d", workflow.ErrMisuse, s.retries)
	}
	if s.timeout < 0 {
		return nil, fmt.Errorf("%w: sqlrecorder: write timeout %s", workflow.ErrMisuse, s.timeout)
	}
	s.pool = dbconn.New(db, dbconn.Settings{
		Dialect: d.name, Bind: d.bind, Prefix: s.prefix, OpenTables: s.openTables(), Retries: s.retries, Timeout: s.timeout,
	})
	return s, nil
}

// table is a table's full name.
func (s *Store) table(name string) string { return s.prefix + name }

var _ recorder.Store = (*Store)(nil)
