package outbox

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

// Entry states as stored in the status column. A delivered entry is
// deleted, so there is no sent state.
const (
	statusPending = "pending" // waiting for a relay, or for its backoff to end
	statusDead    = "dead"    // failed WithMaxAttempts times; never relayed again
)

// MigrationOwner is the ledger owner of the outbox's migrations, distinct
// from sqlstore's, so the two keep separate histories in one ledger table.
// Under WithSchema the recorded owner is "<MigrationOwner>@<schema>".
//
//ds:def id=outbox-migrationowner-kv94uax4 owner=@khanakia stability=stable
const MigrationOwner = "ubgo/workflow/sqlstore/outbox"

// Ledger naming, the same stems sqlstore uses, so an app running both over
// one prefix has one ledger table and one migration lock.
const (
	ledgerStem = "migrations"
	lockStem   = "migrate"
	//ds:def id=outbox-tablestem-bwgtu3j8 owner=@khanakia stability=stable
	tableStem = "outboxes"
	// formerStem is the table's name before the naming convention, which the numbered
	// release's history (legacy.go) names and Migrate renames it from.
	formerStem = "outbox"
)

// defaultTablePrefix starts every table name, as in sqlstore.
//
//ds:def id=outbox-defaulttableprefix-rjhz5epr owner=@khanakia stability=stable
const defaultTablePrefix = "wf_"

// prefixPattern keeps table prefixes to characters every engine accepts
// unquoted, as sqlstore does.
var prefixPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)

// ErrSchemaTooNew means the ledger records an outbox migration this code
// does not know: a newer release migrated the database.
//
//ds:def id=outbox-errschematoonew-fqmc6pdh owner=@khanakia stability=stable
var ErrSchemaTooNew = errors.New("outbox: the database schema is newer than this code")

// Option configures an Outbox.
type Option func(*Outbox)

// WithClock sets the time source of due times, backoff, leases and the
// relay's poll timer. The default is clock.Real.
//
//ds:def id=outbox-withclock-bbxuj3eu owner=@khanakia stability=stable
func WithClock(c clock.Clock) Option {
	return func(o *Outbox) {
		if c != nil {
			o.clk = c
		}
	}
}

// WithTablePrefix sets the prefix of the outbox and ledger table names
// (default "wf_"). It must match ^[a-z][a-z0-9_]{0,30}$.
//
//ds:def id=outbox-withtableprefix-r9udebxk owner=@khanakia stability=stable
func WithTablePrefix(p string) Option { return func(o *Outbox) { o.prefix = p } }

// WithSchema puts the outbox table in the named Postgres schema, as
// sqlstore.WithSchema does: the schema must exist and match the prefix
// pattern; New refuses it on SQLite and MySQL. The migration ledger,
// <prefix>sqlb_migrations, lives in the same schema, its rows owned as
// "<MigrationOwner>@<schema>.<prefix>"; the numbered release's old ledger
// is read from the search_path once, when Migrate adopts it.
//
//ds:def id=outbox-withschema-vyhab4c4 owner=@khanakia stability=stable
func WithSchema(name string) Option { return func(o *Outbox) { o.schema = name } }

// WithoutLegacyMigrationLock stops Migrate taking the migration lock the
// releases before this one took, as sqlstore.WithoutLegacyMigrationLock
// does for sqlstore: on MySQL the lock is now <prefix>migrate qualified by
// the connection's database, and every run also takes the old server-wide
// name, so a worker of an older release starting during a rolling deploy
// still excludes it, but two databases on one server still wait on each
// other while it does. Give it, in the outbox and in sqlstore alike, once
// no release before this one can start against any database of the
// server. Only MySQL changes; LegacyLedger then carries no Lock.
//
//ds:def id=outbox-withoutlegacymigrationlock-f9nn2tkb owner=@khanakia stability=api
func WithoutLegacyMigrationLock() Option { return func(o *Outbox) { o.noLegacyLock = true } }

// IDGenerator returns a new entry ID. The ID is also the idempotency key the
// relay sends for a job without its own, so it must be unique across every
// writer of the table; a duplicate fails Write. An ID is 1 to 64 bytes;
// Write refuses anything else, and fails when the generator returns an
// error, so a broken generator writes nothing.
//
//ds:def id=outbox-idgenerator-4qp6wagb owner=@khanakia stability=stable
type IDGenerator func() (string, error)

// DefaultIDGenerator returns "obx_" and 16 random bytes in hex.
//
//ds:def id=outbox-defaultidgenerator-md5cgbac owner=@khanakia stability=stable
func DefaultIDGenerator() (string, error) { return randomID("obx"), nil }

// WithIDGenerator sets how entry IDs are made (default DefaultIDGenerator),
// for time-sortable IDs (UUIDv7, ULID) or IDs that line up with the app's
// own. A nil generator is ignored.
//
//ds:def id=outbox-withidgenerator-sa4cq8nf owner=@khanakia stability=stable
func WithIDGenerator(g IDGenerator) Option {
	return func(o *Outbox) {
		if g != nil {
			o.ids = g
		}
	}
}

// maxIDLen is the width of the id column (VARCHAR(64)).
//
//ds:def id=outbox-maxidlen-6em72zqk owner=@khanakia stability=stable
const maxIDLen = 64

// WithLogger sets where relays report what they cannot return to a caller
// (a failed enqueue, a dead entry). The default discards.
//
//ds:def id=outbox-withlogger-32st7x3h owner=@khanakia stability=stable
func WithLogger(l *slog.Logger) Option {
	return func(o *Outbox) {
		if l != nil {
			o.log = l
		}
	}
}

// Outbox is one outbox table. Write adds entries inside the app's
// transactions; NewRelay builds the relays that move them to a client. It
// holds no state of its own: every entry is a row.
//
//ds:def id=outbox-outbox-apbjta4y owner=@khanakia stability=stable
type Outbox struct {
	db     *sql.DB
	d      sqlb.Dialect
	engine string
	prefix string
	schema string // Postgres schema (WithSchema); empty: the search_path
	table  string // quoted, schema-qualified <prefix>outboxes
	// formerTable is table under its name before the naming convention,
	// <prefix>outboxes, for the numbered release's history.
	formerTable string
	ids         IDGenerator
	clk         clock.Clock
	log         *slog.Logger
	// noLegacyLock is WithoutLegacyMigrationLock's switch.
	noLegacyLock bool
}

// New returns the outbox over db, whose SQL is written for d (sqlb's
// Postgres, SQLite or MySQL dialect). It opens nothing and starts nothing.
//
//ds:def id=outbox-new-2c322ued owner=@khanakia stability=stable
func New(db *sql.DB, d sqlb.Dialect, opts ...Option) (*Outbox, error) {
	if db == nil || d == nil {
		return nil, fmt.Errorf("%w: outbox.New needs a *sql.DB and a dialect", workflow.ErrInvalid)
	}
	return build(db, d, opts)
}

// build is New without the nil-pool check: InstallScript renders SQL
// text and never touches a pool.
//
//ds:def id=outbox-build-vqqgq3hz owner=@khanakia stability=stable
func build(db *sql.DB, d sqlb.Dialect, opts []Option) (*Outbox, error) {
	if d == nil {
		return nil, fmt.Errorf("%w: the outbox needs a dialect", workflow.ErrInvalid)
	}
	o := &Outbox{db: db, d: d, engine: sqlb.DialectName(d), prefix: defaultTablePrefix, ids: DefaultIDGenerator,
		clk: clock.Real{}, log: slog.New(slog.DiscardHandler)}
	switch o.engine {
	case sqlb.DialectPostgres, sqlb.DialectSQLite, sqlb.DialectMySQL:
	default:
		return nil, workflow.Unsupported("dialect "+o.engine, "the outbox runs on Postgres, SQLite and MySQL")
	}
	for _, opt := range opts {
		opt(o)
	}
	if !prefixPattern.MatchString(o.prefix) {
		return nil, fmt.Errorf("%w: table prefix %q must match %s", workflow.ErrInvalid, o.prefix, prefixPattern)
	}
	if o.schema != "" {
		if o.engine != sqlb.DialectPostgres {
			return nil, workflow.Unsupported("WithSchema on "+o.engine, "only Postgres has schemas inside a database; on MySQL point the pool at the database")
		}
		if !prefixPattern.MatchString(o.schema) {
			return nil, fmt.Errorf("%w: schema %q must match %s", workflow.ErrInvalid, o.schema, prefixPattern)
		}
		o.table = d.QuoteIdent(o.schema) + "." + d.QuoteIdent(o.prefix+tableStem)
		o.formerTable = d.QuoteIdent(o.schema) + "." + d.QuoteIdent(o.prefix+formerStem)
	} else {
		o.table = d.QuoteIdent(o.prefix + tableStem)
		o.formerTable = d.QuoteIdent(o.prefix + formerStem)
	}
	return o, nil
}

// Write adds job to the outbox inside the app's transaction tx and returns
// the entry's ID, which is also the idempotency key the relay sends when
// the job has none. The entry exists only if tx commits. tx must be open on
// the database the outbox lives in. Nothing about the target is checked
// here (the outbox does not know it); a job the target refuses is retried
// with backoff, then dead after WithMaxAttempts.
//
//ds:def id=outbox-outbox-write-pxkp6pag owner=@khanakia stability=stable
func (o *Outbox) Write(ctx context.Context, tx *sql.Tx, job workflow.Job) (string, error) {
	if tx == nil {
		return "", fmt.Errorf("%w: outbox.Write needs a transaction", workflow.ErrInvalid)
	}
	if job.Workflow == "" {
		return "", fmt.Errorf("%w: outbox.Write needs Job.Workflow", workflow.ErrInvalid)
	}
	labels, err := json.Marshal(job.Labels)
	if err != nil {
		return "", fmt.Errorf("outbox: encode labels: %w", err)
	}
	var idem any // NULL unless set
	runAt := int64(0)
	if job.IdempotencyKey != "" {
		idem = job.IdempotencyKey
	}
	if !job.RunAt.IsZero() {
		runAt = job.RunAt.UnixNano()
	}
	id, err := o.newID()
	if err != nil {
		return "", err
	}
	now := o.clk.Now().UnixNano()
	_, err = tx.ExecContext(ctx, o.sql(`INSERT INTO {t} (id, workflow, payload, labels, idem, priority, run_at, status,
		attempts, due, lease_until, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 0, ?)`),
		id, job.Workflow, job.Payload, string(labels), idem, job.Priority, runAt, statusPending, now, now)
	if err != nil {
		return "", fmt.Errorf("outbox: write: %w", err)
	}
	return id, nil
}

// sql turns a fixed statement into the engine's text: {t} becomes the
// quoted outbox table and each ? the dialect's placeholder. The statements
// in this package hold no ? other than parameters and no string literal
// with a brace.
func (o *Outbox) sql(q string) string { return o.placeholders(strings.ReplaceAll(q, "{t}", o.table)) }

// legacySQL is sql for the numbered release's history: {t} becomes the
// table's quoted name before the naming convention.
func (o *Outbox) legacySQL(q string) string {
	return o.placeholders(strings.ReplaceAll(q, "{t}", o.formerTable))
}

// placeholders turns each ? of q into the dialect's placeholder.
func (o *Outbox) placeholders(q string) string {
	if o.d.Placeholder(1) == "?" {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r == '?' {
			n++
			b.WriteString(o.d.Placeholder(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// newID asks the generator for an entry ID and checks it fits the column.
//
//ds:def id=outbox-outbox-newid-bdweqjrb owner=@khanakia stability=stable
func (o *Outbox) newID() (string, error) {
	id, err := o.ids()
	if err != nil {
		return "", fmt.Errorf("outbox: generate an entry id: %w", err)
	}
	if id == "" || len(id) > maxIDLen {
		return "", fmt.Errorf("%w: the id generator returned %q; an entry id is 1 to %d bytes", workflow.ErrInvalid, id, maxIDLen)
	}
	return id, nil
}

// randomID returns prefix, an underscore and 16 random bytes in hex: the
// default entry ID and every lease token. It panics only if the operating
// system's random source fails, which crypto/rand documents as never
// returning an error on supported platforms.
//
//ds:def id=outbox-randomid-ms2ck98b owner=@khanakia stability=stable
func randomID(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return prefix + "_" + hex.EncodeToString(b[:])
}

// owner is the ledger owner of the outbox's list in this outbox: under
// WithSchema it carries "@<schema>", because the ledger table is shared.
func (o *Outbox) owner() string {
	if o.schema == "" {
		return MigrationOwner
	}
	return MigrationOwner + "@" + o.schema
}
