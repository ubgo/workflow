package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/ddl"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// sqlstore's tables in contrib/migrate's auto mode. Every store hands its
// tables (tables.go) to migrate.Auto as a contribution of its own owner,
// and an application that migrates its own modules the same way passes
// them in its one Auto call (Client.Contributions, with
// Client.LegacyLedgers in its Config.Legacy), so the whole database is on
// one ledger. Client.Migrate and each store's Migrate are that call for an
// application that uses sqlstore alone.
//
// Databases the numbered releases migrated keep their history in the old
// ledger, <prefix>migrations, which auto mode only reads: each row is
// checked once against the numbered script it names (legacy.go) and copied
// into the auto-mode ledger as a baseline row, so nothing runs again. The
// old ledger is never written. The tables those releases made are renamed
// to the convention's names in the same run (decl.Builder.Renames), so a release from
// before auto mode no longer starts beside this one.

// Ledger owners. Each store keeps its own owner, so a database used only
// for, say, uniqueness locks holds only that store's table and rows. Under
// WithSchema, or a table prefix other than the default, the recorded owner
// ends in "@<instance>" (instanceSuffix), so two sqlstore instances in one
// database never share ledger rows.
const (
	// MigrationOwner is the owner of the queue's tables, the ones
	// Client.Start needs.
	//
	//ds:def id=sql-migrationowner-abfzxxtf owner=@khanakia stability=stable
	MigrationOwner = "ubgo/workflow/sqlstore"
	// UniqueMigrationOwner is UniqueStore's owner.
	//
	//ds:def id=sql-uniquemigrationowner-69t5td7t owner=@khanakia stability=stable
	UniqueMigrationOwner = "ubgo/workflow/sqlstore/unique"
)

// Generation is the generation of every owner's declared tables: 1 for the
// shape the numbered migrations left (the queue's 015_run_scopes and each
// store's 001 or 002), 2 for the naming convention (plural tables, indexes
// named <type>_<columns>, each renamed in place from its former name). Raise an
// owner's generation with every change to its tables or statements;
// TestGenerations fails the change that forgets.
//
//ds:def id=sql-generation-t2v7mq4k owner=@khanakia stability=stable
const Generation = 2

// Ledger naming. Both derive from the table prefix (WithTablePrefix), so
// two prefixes in one database keep separate ledgers and separate locks.
const (
	// ledgerStem is the numbered releases' ledger, <prefix>migrations,
	// which auto mode only reads (LegacyLedgers).
	//
	//ds:def id=sql-ledgerstem-bnbpm838 owner=@khanakia stability=stable
	ledgerStem = "migrations"
	// lockStem is the migration lock's key, <prefix>migrate (SQLite's lock
	// table <prefix>migrate_lock), the one every release has taken, so a
	// numbered release still migrating and an auto-mode release exclude
	// each other.
	//
	//ds:def id=sql-lockstem-3wfkz59q owner=@khanakia stability=stable
	lockStem = "migrate"
)

// part is one owner's tables and the numbered migrations that made them.
type part struct {
	owner  string
	tables func() []table
	// known is the owner's numbered migrations as they ran (legacy.go).
	known func() []migrate.Migration
}

// The parts Client.Migrate applies, in the order it applies them.
func (s *store) clientParts() []part {
	return []part{
		{MigrationOwner, queueTables, s.migrations},
		{UniqueMigrationOwner, uniqueTables, s.uniqueMigrations},
		{DebounceMigrationOwner, debounceTables, s.debounceMigrations},
		{OutputMigrationOwner, outputTables, s.outputMigrations},
		{JournalMigrationOwner, journalTables, s.journalMigrations},
		{BucketMigrationOwner, bucketTables, s.bucketMigrations},
		{DataMigrationOwner, dataTables, s.dataMigrations},
		{InboxMigrationOwner, inboxTables, s.inboxMigrations},
	}
}

// partOf is the Client part of owner.
func (s *store) partOf(owner string) part {
	for _, p := range s.clientParts() {
		if p.owner == owner {
			return p
		}
	}
	panic("sqlstore: no part " + owner)
}

// instanceSuffix is "@<instance>" for a store under WithSchema or a
// non-default table prefix, else empty: "@<schema>.<prefix>" under
// WithSchema, "@<prefix>" otherwise.
func (s *store) instanceSuffix() string {
	switch {
	case s.schema != "":
		return "@" + s.schema + "." + s.prefix
	case s.prefix != defaultTablePrefix:
		return "@" + s.prefix
	}
	return ""
}

// ownerName is base's owner in this store's ledger.
func (s *store) ownerName(base string) string { return base + s.instanceSuffix() }

// contribution is p's contribution, with stmts run after its tables.
func (s *store) contribution(p part, stmts ...migrate.Statement) migrate.Contribution {
	return migrate.Contribution{Owner: s.ownerName(p.owner), Generation: Generation, Tables: s.builds(p.tables()), Statements: stmts, Renames: s.renames(p.tables())}
}

// legacyLedger is p's entry in Config.Legacy: the rows of p's numbered
// migrations in <prefix>migrations, recorded there under s.owner(p.owner),
// read where the numbered releases kept it, unqualified (on the search path
// under WithSchema too), and copied under this store's owner into this
// store's ledger after each is checked against its script in Known. A row
// of another owner (another store, or an app's own migrations in a ledger
// of the same name) is left to its own entry. Its Lock is the lock older
// releases took (decl.LegacyLock), unless WithoutLegacyMigrationLock. It is
// kept complete for the numbered releases (decl.LegacyCompletion): on a
// database auto mode made, the table is created and given every numbered
// migration, as those releases wrote it; not under WithSchema.
func (s *store) legacyLedger(p part) migrate.LegacyLedger {
	from, to := s.owner(p.owner), s.ownerName(p.owner)
	known := p.known()
	for i := range known {
		known[i].Owner = to
	}
	return migrate.LegacyLedger{
		Table: s.prefix + ledgerStem,
		Owner: to,
		Known: known,
		Lock:  decl.LegacyLock(s.lockKey(), s.noLegacyLock),
		// Kept complete for the numbered releases (decl.LegacyCompletion).
		Complete: decl.LegacyCompletion(from, s.schema),
		Translate: func(r migrate.LegacyRow) (migrate.LegacyRow, error) {
			if r.Owner == from {
				r.Owner = to
			}
			return r, nil
		},
	}
}

// lockKey is the name of the migration lock every release has taken:
// <prefix>migrate, qualified by the schema under WithSchema, so migrating
// one schema does not wait on another. On MySQL this release qualifies it
// by the database (decl.LedgerLock) and older releases took it as it is
// (decl.LegacyLock).
func (s *store) lockKey() string {
	if s.schema != "" {
		return s.schema + "." + s.prefix + lockStem
	}
	return s.prefix + lockStem
}

// migrateConfig is the migrate.Config this store migrates with: the ledger
// <prefix>sqlb_migrations, in the store's schema under WithSchema (beside
// its tables, so the role that migrates needs CREATE on that schema only)
// and where an unqualified name resolves otherwise, the lock every release
// has taken (lockKey, per database on MySQL: decl.LedgerLock), legacy, and
// the newer-database policy of WithNewerSchema.
func (s *store) migrateConfig(legacy []migrate.LegacyLedger) migrate.Config {
	newer := migrate.NewerRefuse
	if s.allowNewer {
		newer = migrate.NewerRefuseBreaking
	}
	return migrate.Config{
		Dialect: s.d,
		Ledger:  migrate.LedgerConfig{Schema: s.schema, Table: s.ledger(), Lock: decl.LedgerLock(s.engine, s.lockKey())},
		Legacy:  legacy,
		Newer:   newer,
	}
}

// Contributions returns the contribution of every owner Client.Migrate
// applies: the queue's (MigrationOwner, with its data steps), then
// UniqueStore's, DebounceStore's, OutputStore's, JournalStore's,
// BucketStore's, DataStore's and Inbox's. An application that migrates its
// own modules with contrib/migrate passes them in its one migrate.Auto
// call, with LegacyLedgers in its Config.Legacy, instead of calling
// Migrate. AggregateStore, LineageStore, DisableStore and the outbox are
// not in it: each has a Contribution of its own, for the apps that use it.
//
//ds:def id=sql-client-contributions-r8n3vq6x owner=@khanakia stability=stable
func (c *Client) Contributions() []migrate.Contribution {
	ps := c.st.clientParts()
	out := make([]migrate.Contribution, 0, len(ps))
	for i, p := range ps {
		if i == 0 {
			out = append(out, c.st.contribution(p, c.queueStatements()...))
			continue
		}
		out = append(out, c.st.contribution(p))
	}
	return out
}

// LegacyLedgers returns Config.Legacy's entry for every owner of
// Contributions, in the same order: the rows the numbered releases recorded
// in <prefix>migrations, each checked once against the migration it names
// and adopted as a baseline row. A row no numbered release of this code
// wrote is reported as one a newer release ran. The old ledger is only
// read.
//
//ds:def id=sql-client-legacyledgers-c5w9kd3m owner=@khanakia stability=stable
func (c *Client) LegacyLedgers() []migrate.LegacyLedger {
	ps := c.st.clientParts()
	out := make([]migrate.LegacyLedger, len(ps))
	for i, p := range ps {
		out[i] = c.st.legacyLedger(p)
	}
	return out
}

// MigrateConfig is the migrate.Config Client.Migrate runs Auto with: the
// ledger <prefix>sqlb_migrations (in the store's schema under WithSchema,
// beside its tables) under the lock every sqlstore release has taken
// (<prefix>migrate, schema-qualified under WithSchema; on MySQL qualified
// by the connection's database, so two databases on one server never wait
// on each other), LegacyLedgers, whose Lock is that name as older releases
// took it (server-wide on MySQL; see WithoutLegacyMigrationLock), and
// NewerRefuse (NewerRefuseBreaking under WithNewerSchema). Use it with
// Contributions for migrate.PlanDB, Check, Inspect or the contrib/migrate
// command line, so they plan exactly as Migrate runs.
//
//ds:def id=sql-client-migrateconfig-p4x8tn2w owner=@khanakia stability=stable
func (c *Client) MigrateConfig() migrate.Config { return c.st.migrateConfig(c.LegacyLedgers()) }

// Migrate brings the database to this release's tables with migrate.Auto
// over Contributions and MigrateConfig: on a fresh database it creates
// every table; on one the numbered releases migrated it adopts their rows
// and runs nothing again; on one an auto-mode release migrated it creates
// what this release added. Every change commits with its ledger row, under
// the migration lock, so concurrent Migrate calls from several processes
// are safe. It never drops anything, and Start never migrates: running it
// is the deploy's decision. It refuses with ErrSchemaTooNew a database a
// newer release migrated (WithNewerSchema lets it live with an additive
// one, applying nothing), and with the migrate error (ErrRefused,
// ErrNotInPhase1, ErrChecksumMismatch) a database it cannot bring to its
// tables, naming each difference; nothing of that owner changed.
// Client.UniqueStore, DebounceStore, OutputStore, JournalStore,
// BucketStore, DataStore and Inbox need no Migrate of their own.
//
//ds:def id=sql-client-migrate-vdt8uy3d owner=@khanakia stability=stable
func (c *Client) Migrate(ctx context.Context) error {
	return c.st.auto(ctx, c.LegacyLedgers(), c.Contributions()...)
}

// auto runs migrate.Auto over cs with legacy, as Migrate does.
func (s *store) auto(ctx context.Context, legacy []migrate.LegacyLedger, cs ...migrate.Contribution) error {
	cfg := s.migrateConfig(legacy)
	if _, err := migrate.Auto(ctx, s.db, cfg, cs...); err != nil {
		if errors.Is(err, migrate.ErrNewerDatabase) || errors.Is(err, migrate.ErrUnknownMigration) {
			if terr := s.tooNew(ctx, cfg, cs); terr != nil {
				return terr
			}
		}
		return fmt.Errorf("sqlstore: migrate: %w", s.mark(err))
	}
	return nil
}

// migrateOne is a store's Migrate: Auto over p alone.
func (s *store) migrateOne(ctx context.Context, p part) error {
	return s.auto(ctx, []migrate.LegacyLedger{s.legacyLedger(p)}, s.contribution(p))
}

// ErrSchemaTooNew means a newer release of sqlstore migrated the database:
// its ledger records changes this code does not know. Running older code
// against it could write rows the new schema does not expect, so Migrate
// and Start refuse it, unless WithNewerSchema says the code may live with
// an additive one. The error is a *SchemaTooNewError naming the changes.
//
//ds:def id=sql-errschematoonew-ry9z2uyp owner=@khanakia stability=stable
var ErrSchemaTooNew = errors.New("sqlstore: the database schema is newer than this code")

// SchemaTooNewError names what the database has that this code does not.
// It matches ErrSchemaTooNew under errors.Is, and the migrate error it came
// from (migrate.ErrNewerDatabase or migrate.ErrUnknownMigration) through
// Unwrap.
//
//ds:def id=sql-schematoonewerror-uzbczmue owner=@khanakia stability=api
type SchemaTooNewError struct {
	// Unknown is what a newer release recorded, per owner: each numbered
	// migration this code does not know by name, or "generation <n>" for an
	// owner a newer release moved to generation n; sqlstore's own bare,
	// another store's with its last path element (unique/generation 2).
	Unknown []string
	// Missing, set only under WithNewerSchema, are the breaking changes a
	// newer release recorded (a rename, a drop): this code cannot live with
	// the database even though newer schemas are allowed.
	Missing []string
	// Err is the migrate error the refusal came from.
	Err error
}

func (e *SchemaTooNewError) Error() string {
	msg := ErrSchemaTooNew.Error() + ": " + strings.Join(e.Unknown, ", ")
	if len(e.Missing) > 0 {
		return msg + ", with breaking change(s) " + strings.Join(e.Missing, ", ") + "; this client cannot run on it"
	}
	return msg + "; upgrade this client"
}

// Is makes errors.Is(err, ErrSchemaTooNew) true.
func (e *SchemaTooNewError) Is(target error) bool { return target == ErrSchemaTooNew }

// Unwrap is the migrate error.
func (e *SchemaTooNewError) Unwrap() error { return e.Err }

// WithNewerSchema lets this client run on a database a newer release of
// sqlstore migrated, as long as that release only added to the schema.
//
// Why it exists: a platform that upgrades a service and moves it back to
// the previous version when the new one fails its check finds the database
// already migrated by the new version. sqlstore's changes only add
// (tables, columns with defaults, indexes), so the previous version can run
// on that schema, but by default Migrate and Start refuse it with
// ErrSchemaTooNew, and going back would need a restore that loses
// everything written since.
//
// With the option Migrate runs Auto under migrate.NewerRefuseBreaking: it
// changes nothing for an owner the database is newer for, runs none of its
// data steps, and returns nil, and Start starts. A newer release that
// recorded a breaking change (a rename, a drop) is still refused with a
// *SchemaTooNewError whose Missing names it. A database that is not newer
// is migrated exactly as without the option. MigrationStatus says what the
// ledger holds, for a caller that reports it. The default is unchanged:
// without the option a newer schema is refused (migrate.NewerRefuse).
//
//ds:def id=sql-withnewerschema-ynj789gm owner=@khanakia stability=api
func WithNewerSchema() Option { return func(cl *Client) { cl.allowNewer = true } }

// ledger is the auto-mode ledger table: WithMigrationLedger's, or
// <prefix>sqlb_migrations.
func (s *store) ledger() string {
	if s.ledgerTable != "" {
		return s.ledgerTable
	}
	return s.prefix + migrate.DefaultLedgerTable
}

// WithMigrationLedger names the auto-mode ledger table Migrate,
// MigrationStatus, MigrateConfig and Start's version check use, instead of
// <prefix>sqlb_migrations.
//
// Why it exists: an application that runs one migrate.Auto for its whole
// database passes Contributions with a ledger of its own (one table for
// every module and library, say sqlb_migrations); without the option
// Start's check for a database a newer release migrated read
// <prefix>sqlb_migrations, which that application never writes, and so
// never found one. With it the store reads the ledger the application's run
// writes. The name is a plain identifier, used as it is (in the store's
// schema under WithSchema); New refuses another with workflow.ErrInvalid.
//
//ds:def id=sql-withmigrationledger-k7q2xv9m owner=@khanakia stability=api
func WithMigrationLedger(table string) Option { return func(cl *Client) { cl.ledgerTable = table } }

// WithoutLegacyMigrationLock stops Migrate taking the migration lock the
// releases before this one took, once none of them can start any more.
//
// Why it exists: on MySQL a GET_LOCK name belongs to the server, not to a
// database, and every release up to v0.2.8 locked its migrations with the
// name <prefix>migrate alone, so two applications on one MySQL server,
// each in a database of its own, waited on each other's migrations, and a
// bounded wait failed because of another database's run. This release
// locks with that name qualified by the connection's database. To keep a
// rolling upgrade safe, where a worker of an older release may start and
// migrate the same database at the same moment (on a fresh database both
// create the same tables), every run also takes the old server-wide name
// (each LegacyLedgers entry's Lock), so the two still exclude each other;
// while it does, two databases on one server still wait on each other.
// When no release before this one can start against any database of the
// server, give this option and the old name is no longer taken. Only MySQL
// changes: on Postgres and SQLite the old lock is the ledger's own and is
// taken either way. LegacyLedgers then carry no Lock, for an application
// that puts them in its own Config.Legacy.
//
//ds:def id=sql-withoutlegacymigrationlock-hswjhfux owner=@khanakia stability=api
func WithoutLegacyMigrationLock() Option { return func(cl *Client) { cl.noLegacyLock = true } }

// MigrationStatus compares the database with every owner Client.Migrate
// applies without changing anything: no lock, no table created. It is
// migrate.StatusOf over migrate.Inspect with MigrateConfig: Unknown is what
// a newer release recorded, Applied the ledger's rows (a numbered release's
// rows LegacyLedgers would adopt included), Pending what Migrate would
// apply, Changed what ran with another script than this code has. Its
// error is a refusal Migrate would stop on for another reason than a newer
// database.
//
//ds:def id=sql-client-migrationstatus-vrppc2d3 owner=@khanakia stability=api
func (c *Client) MigrationStatus(ctx context.Context) (migrate.Status, error) {
	sts, err := migrate.Inspect(ctx, c.st.db, c.MigrateConfig(), c.Contributions()...)
	if err != nil {
		return migrate.Status{}, fmt.Errorf("sqlstore: migration status: %w", c.st.mark(err))
	}
	return migrate.StatusOf(sts)
}

// checkStartVersion is Start's version check: a database a newer release
// migrated is refused with a *SchemaTooNewError, unless WithNewerSchema
// lets this code live with it. Only that is checked: a pending change is
// Migrate's business, and Start's table check (checkSchema) reports a
// missing table.
func (c *Client) checkStartVersion(ctx context.Context) error {
	return c.st.tooNew(ctx, c.MigrateConfig(), c.Contributions())
}

// tooNew is a *SchemaTooNewError when cfg's policy refuses the database for
// being newer than cs, else nil. It reads; it never writes.
func (s *store) tooNew(ctx context.Context, cfg migrate.Config, cs []migrate.Contribution) error {
	sts, err := migrate.Inspect(ctx, s.db, cfg, cs...)
	if err != nil {
		return fmt.Errorf("sqlstore: read the migration ledger: %w", s.mark(err))
	}
	var unknown, missing []string
	var cause error
	for _, st := range sts {
		if !st.Newer {
			continue
		}
		refused := st.Refusal != nil && (errors.Is(st.Refusal, migrate.ErrNewerDatabase) || errors.Is(st.Refusal, migrate.ErrUnknownMigration))
		if !refused {
			continue
		}
		if cause == nil {
			cause = st.Refusal
		}
		for _, r := range st.Unknown {
			unknown = append(unknown, s.displayName(st.Owner, r.Name))
		}
		if len(st.Unknown) == 0 {
			// Newer by its generation alone: a release that only added.
			unknown = append(unknown, s.displayName(st.Owner, fmt.Sprintf("generation %d", st.Recorded)))
		}
		if s.allowNewer {
			for _, r := range st.Breaking {
				missing = append(missing, s.displayName(st.Owner, r.Name))
			}
		}
	}
	if cause == nil {
		return nil
	}
	sort.Strings(unknown)
	sort.Strings(missing)
	return &SchemaTooNewError{Unknown: unknown, Missing: missing, Err: cause}
}

// displayName is how an error names a ledger row: the queue's bare,
// another store's with its owner's last path element (unique/state/7).
func (s *store) displayName(owner, name string) string {
	base := strings.TrimSuffix(owner, s.instanceSuffix())
	if base == MigrationOwner {
		return name
	}
	return base[strings.LastIndex(base, "/")+1:] + "/" + name
}

// queueStatements is the queue's data work, run after its tables: the
// backfills the numbered migrations 003, 004, 006 and 008 ran beside their
// tables, and 005's label index backfill. Each backfill is that migration's
// work (IsMigration), so it runs only on a database older than the
// migration, where the rows it fills were written without it; a database
// that ran the migration records it without running it, and a fresh one
// runs it over empty tables. Each names its tables as they are now, and,
// through Formerly, as they were before the naming convention, so a database whose
// ledger recorded the old text counts it as run.
func (c *Client) queueStatements() []migrate.Statement {
	now, was := c.backfills(c.st.sqlTable), c.backfills(c.st.sqlTableFormerly)
	return []migrate.Statement{
		// 003: every run gets its run_exts row (the default queue, its
		// idempotency key while it holds one).
		migrate.Once("backfill_run_ext", now.runExt).Formerly(was.runExt).IsMigration("003_queues_admin"),
		// 004: runs ended with workflow.Discard before it had a status of
		// its own were stored cancelled with run_ext.discarded = 1.
		migrate.Once("discarded_status", now.discarded).Formerly(was.discarded).IsMigration("004_run_states_chain"),
		// 005: the label index of every run written before it, in Go,
		// since no statement decodes the JSON labels portably.
		migrate.Step("index_labels", 1, c.indexLabelsStep),
		// 006: every schedule gets its schedule_lasts row (allow, never
		// fired).
		migrate.Once("backfill_schedule_last", now.scheduleLast).Formerly(was.scheduleLast).IsMigration("006_schedule_history"),
		// 008: every run gets its run_infos row (no tenant, no output, no
		// deadline).
		migrate.Once("backfill_run_info", now.runInfo).Formerly(was.runInfo).IsMigration("008_run_info_nodes"),
	}
}

// backfillScripts are the one-time backfills of queueStatements.
type backfillScripts struct {
	runExt, discarded, scheduleLast, runInfo migrate.EngineScript
}

// backfills is each backfill of queueStatements over the tables table
// names: sqlTable for the text a run sends, sqlTableFormerly for the text
// a release before the naming convention recorded.
func (c *Client) backfills(table func(stem string) sqlb.Table) backfillScripts {
	d := c.st.d
	runs, ext, sched, last, info := table(tblRuns), table(tblRunExt), table(tblSchedules), table(tblScheduleLast), table(tblRunInfo)
	runID, runIdem, runStatus := sqlb.Col[string](runs, "id"), sqlb.Col[*string](runs, "idem_active"), sqlb.Col[string](runs, "status")
	extRun := sqlb.Col[string](ext, "run_id")
	schedID, lastSched := sqlb.Col[string](sched, "id"), sqlb.Col[string](last, "schedule_id")
	infoRun := sqlb.Col[string](info, "run_id")
	str := func(v string) sqlb.Expr[string] { return sqlb.Param(v) }
	zero := sqlb.Param[int64](0)
	return backfillScripts{
		runExt: migrate.Write(sqlb.NewInsert(d).Into(ext).
			Columns(extRun, sqlb.Col[string](ext, "queue"), sqlb.Col[*string](ext, "idem_key"), sqlb.Col[int64](ext, "started_at"), sqlb.Col[int64](ext, "discarded")).
			Select(sqlb.NewSelect(d).Exprs(runID, str(workflow.DefaultQueue), runIdem, zero, zero).From(runs).
				Where(sqlb.NotInSubquery(runID, sqlb.NewSelect(d).Exprs(extRun).From(ext))))),
		discarded: migrate.Write(sqlb.NewUpdate(d).Table(runs).Set(sqlb.Set(runStatus, runDiscarded)).
			Where(sqlb.Eq(runStatus, runCancelled), sqlb.InSubquery(runID,
				sqlb.NewSelect(d).Exprs(extRun).From(ext).Where(sqlb.Eq(sqlb.Col[int64](ext, "discarded"), 1))))),
		scheduleLast: migrate.Write(sqlb.NewInsert(d).Into(last).
			Columns(lastSched, sqlb.Col[string](last, "overlap"), sqlb.Col[int64](last, "last_fire"), sqlb.Col[string](last, "last_run")).
			Select(sqlb.NewSelect(d).Exprs(schedID, str(""), zero, str("")).From(sched).
				Where(sqlb.NotInSubquery(schedID, sqlb.NewSelect(d).Exprs(lastSched).From(last))))),
		runInfo: migrate.Write(sqlb.NewInsert(d).Into(info).
			Columns(infoRun, sqlb.Col[string](info, "tenant"), sqlb.Col[int64](info, "has_output"), sqlb.Col[string](info, "nodes"),
				sqlb.Col[int64](info, "deadline"), sqlb.Col[string](info, "timeout")).
			Select(sqlb.NewSelect(d).Exprs(runID, str(""), zero, str("[]"), zero, str("")).From(runs).
				Where(sqlb.NotInSubquery(runID, sqlb.NewSelect(d).Exprs(infoRun).From(info))))),
	}
}

// indexLabelsStep is the label index backfill as a migrate step: every run
// past the watermark, in the step's transaction, under the migration lock.
func (c *Client) indexLabelsStep(ctx context.Context, tx sqlb.DBTX) error {
	var n int64
	if err := c.st.one(ctx, tx, "SELECT COUNT(*) FROM {locks} WHERE name = ?", []any{labelsLockName}, &n); err != nil {
		return err
	}
	if n == 0 {
		if _, err := c.st.exec(ctx, tx, "INSERT INTO {locks} (name, n) VALUES (?, 0)", labelsLockName); err != nil {
			return err
		}
	}
	for {
		_, more, err := c.indexLabelChunk(ctx, tx)
		if err != nil || !more {
			return err
		}
	}
}

// InstallScript is the DDL that creates, on an empty database, every table
// Client.Migrate creates, for dialect d and the table options among opts
// (WithTablePrefix, WithSchema; the others are ignored), rendered from the
// declarations by migrate.Install. It is for teams whose DDL goes through
// goose, Atlas, Flyway, Liquibase or a DBA review, or whose app user has no
// DDL rights: apply it in your own pipeline. Start checks that every table
// is readable, not the ledger, so a schema applied this way starts as is;
// a later Migrate finds the tables equal to the declarations and only
// records them. For a database that already exists, the change a release
// needs is migrate.PlanDB over Contributions and MigrateConfig (its
// Changes.SQL), or the contrib/migrate command line's sql command.
//
//ds:def id=sql-installscript-m3c7wq9z owner=@khanakia stability=stable
func InstallScript(d sqlb.Dialect, opts ...Option) (ddl.Script, error) {
	c, err := build(nil, d, opts)
	if err != nil {
		return nil, err
	}
	return migrate.Install(c.Contributions()...)
}
