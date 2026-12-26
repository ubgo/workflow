package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SchemaVersion is the version of the tables this release writes. Migrate
// records it in the <prefix>schemas table, so a later release knows which
// steps to apply: 1 is the first schema, 2 the naming convention (the tables and
// indexes named by the naming convention, renamed in place from version
// 1's names by Migrate).
//
//ds:def id=sqlrec-schemaversion-scf4u7mm owner=@khanakia stability=stable
const SchemaVersion = 2

// The table names, after the prefix (WithTablePrefix).
const (
	tableRuns   = "runs"
	tableSteps  = "steps"
	tableEvents = "events"
	tableLabels = "labels"
	tableSchema = "schemas"
	// tableArchive is WithArchiveTable's table. It is opt-in and not part
	// of SchemaVersion: Migrate creates it, idempotently, only for a store
	// with that option, so the default schema and its version stay as
	// they were.
	tableArchive = "archives"
	// formerTableSchema and formerTableArchive are the two tables' names
	// before the naming convention (SchemaVersion 1), which Migrate renames them from.
	formerTableSchema  = "schema"
	formerTableArchive = "archive"
)

// Column widths of the identifier columns. Identifiers longer than these
// are refused by the core's validation before they reach a store (workflow
// and queue names, tenants, sources), or are engine IDs well below them.
const (
	keyWidth    = 255
	nameWidth   = 255
	sourceWidth = 64
	refWidth    = 256
	statusWidth = 32
	// mysqlLabelPrefix is how much of a label value MySQL indexes; values
	// are TEXT, and InnoDB indexes only a prefix of TEXT.
	mysqlLabelPrefix = 191
)

// table returns the quoted name of a table.
func (s *Store) table(name string) string { return s.d.quote(s.prefix + name) }

// ddl returns the statements that create the version-1 schema, each
// idempotent (render).
func (s *Store) ddl() []string {
	return s.render([]tableDef{
		runsTable(s.d),
		stepsTable(s.d),
		eventsTable(s.d),
		labelsTable(s.d),
		schemaTable(s.d),
	})
}

// MigrationScripts returns the statements Migrate runs, for an app that
// applies schema changes with its own migration tool instead. After running
// them, the app inserts SchemaVersion into the <prefix>schemas table, or
// calls Migrate once, which then only records the version. They create the
// tables; a database of SchemaVersion 1 is renamed to this release's names
// by Migrate (renameToConventionNames), not by these statements. With
// WithArchiveTable they end with the archive table's statements, which are
// idempotent and recorded by no version.
//
//ds:def id=sqlrec-store-migrationscripts-xbepgg67 owner=@khanakia stability=stable
func (s *Store) MigrationScripts() []string {
	if s.archiveTable {
		return append(s.ddl(), s.archiveDDL()...)
	}
	return s.ddl()
}

// Migrate creates the store's tables and indexes when they are missing and
// records SchemaVersion. A database an earlier release made (SchemaVersion
// 1) has its tables and indexes renamed to the convention's names in place first, rows
// and all. It is idempotent and safe to run on every start;
// two processes running it at once both succeed. It refuses a database
// whose recorded version is newer than this release knows (an older binary
// against a newer schema), with an error naming both versions. With
// WithArchiveTable it also creates the archive table and its indexes when
// missing, on every call (they are idempotent and outside SchemaVersion).
//
//ds:def id=sqlrec-store-migrate-63gjrdbn owner=@khanakia stability=stable
func (s *Store) Migrate(ctx context.Context) error {
	have, former, err := s.schemaVersion(ctx)
	if err != nil {
		return err
	}
	if have > SchemaVersion {
		return fmt.Errorf("sqlrecorder: the database schema is version %d, newer than this release's %d", have, SchemaVersion)
	}
	if have < SchemaVersion {
		if former {
			if err := s.renameToConventionNames(ctx); err != nil {
				return err
			}
		}
		if err := s.migrateSchema(ctx); err != nil {
			return err
		}
	}
	if s.archiveTable {
		for _, stmt := range s.archiveDDL() {
			if err := s.execRetry(ctx, stmt); err != nil {
				return fmt.Errorf("sqlrecorder: migrate the archive table: %w\n%s", err, stmt)
			}
		}
	}
	return nil
}

// migrateSchema creates the schema and records SchemaVersion beside the
// versions an earlier release recorded.
func (s *Store) migrateSchema(ctx context.Context) error {
	for _, stmt := range s.ddl() {
		if err := s.execRetry(ctx, stmt); err != nil {
			return fmt.Errorf("sqlrecorder: migrate: %w\n%s", err, stmt)
		}
	}
	a := &args{d: s.d}
	from := ""
	if s.d == MySQL {
		from = " FROM DUAL" // MySQL needs a FROM before WHERE
	}
	tbl := s.table(tableSchema)
	ins := "INSERT INTO " + tbl + " (" + s.d.quote("version") + ") SELECT " + a.add(SchemaVersion) + from +
		" WHERE NOT EXISTS (SELECT 1 FROM " + tbl + " AS x WHERE x." + s.d.quote("version") + " >= " + a.add(SchemaVersion) + ")"
	if err := s.execRetry(ctx, ins, a.vals...); err != nil {
		return fmt.Errorf("sqlrecorder: record schema version: %w", err)
	}
	return nil
}

// execRetry runs one idempotent migration statement, again on a
// contention error or a catalog race: two processes creating the same
// table or index at once can collide inside the engine's catalog even
// with IF NOT EXISTS (Postgres reports the relation or its row type as
// already existing, 42P07 or 42710, or a unique violation in pg_type),
// and the retry then finds the object and skips it.
func (s *Store) execRetry(ctx context.Context, stmt string, vals ...any) error {
	again := func(err error) bool { return s.retryable(err) || catalogRace(err) }
	return s.retryOn(ctx, again, func() error {
		_, err := s.db.ExecContext(ctx, stmt, vals...)
		return err
	})
}

// catalogRaceMarkers are the errors of an IF NOT EXISTS statement that
// lost a race with the same statement of another process: Postgres
// duplicate_table (42P07, also for an index) and duplicate_object (42710,
// the table's row type), MySQL ER_TABLE_EXISTS_ERROR (1050). They are
// migration-only: a write never creates a catalog object, so they are not
// part of DefaultRetryable.
var catalogRaceMarkers = []string{"42P07", "42710", "Error 1050"}

// catalogRace reports whether err is a lost IF NOT EXISTS race (see
// catalogRaceMarkers).
func catalogRace(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, m := range catalogRaceMarkers {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}

// retry runs fn up to the store's attempts while it fails with a
// contention error, with a short growing pause between tries, and returns
// its last error.
func (s *Store) retry(ctx context.Context, fn func() error) error {
	return s.retryOn(ctx, s.retryable, fn)
}

// retryOn is retry with its own test of which errors are worth a retry.
func (s *Store) retryOn(ctx context.Context, again func(error) bool, fn func() error) error {
	var err error
	for attempt := 1; attempt <= s.attempts; attempt++ {
		if err = fn(); err == nil || !again(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt*attempt) * time.Millisecond):
		}
	}
	return err
}

// schemaVersion reads the recorded version: 0 when the schema table does
// not exist yet or is empty. A database an earlier release made keeps its
// versions in the schema table's former name (formerTableSchema), read when
// this release's is missing; former is true when the version came from
// there. The read is retried on a contention error like
// the statements after it: on a fresh SQLite file another process switching
// the journal to WAL makes it fail at once with SQLITE_BUSY.
func (s *Store) schemaVersion(ctx context.Context) (version int, former bool, err error) {
	for _, table := range []string{tableSchema, formerTableSchema} {
		v, err := s.versionIn(ctx, table)
		if err == nil {
			return v, table == formerTableSchema, nil
		}
		// A missing table reads as no version; Migrate creates it. Any
		// other failure (no connection) is the caller's to see.
		if !missingTable(err) {
			return 0, false, fmt.Errorf("sqlrecorder: read schema version: %w", err)
		}
	}
	return 0, false, nil
}

// versionIn is the highest version recorded in table, 0 when it is empty.
func (s *Store) versionIn(ctx context.Context, table string) (int, error) {
	var v int
	err := s.retry(ctx, func() error {
		v = 0
		err := s.db.QueryRowContext(ctx, "SELECT MAX("+s.d.quote("version")+") FROM "+s.table(table)).Scan(&nullInt{&v})
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	return v, err
}

// missingTable reports whether err is "table does not exist" on any engine.
func missingTable(err error) bool {
	msg := err.Error()
	for _, m := range []string{"does not exist", "no such table", "doesn't exist", "42P01", "Error 1146"} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}

// nullInt scans a nullable integer into an int, NULL as 0.
type nullInt struct{ dst *int }

func (n *nullInt) Scan(v any) error {
	var ni sql.NullInt64
	if err := ni.Scan(v); err != nil {
		return err
	}
	*n.dst = int(ni.Int64)
	return nil
}
