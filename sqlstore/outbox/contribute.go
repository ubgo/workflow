package outbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/ddl"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// The outbox table in contrib/migrate's auto mode, declared once, as
// sqlstore's tables are: an application that migrates its modules with
// contrib/migrate passes Contribution in its one migrate.Auto call, with
// LegacyLedger in its Config.Legacy; Migrate is that call for an
// application that uses the outbox alone. A database the numbered release
// migrated is adopted from the old ledger, which is only read.

// Generation is the generation of the outbox's declared table: 1 for the
// shape 001_outbox left. Raise it with every change to the table.
const Generation = 1

// table is the outbox table as it stands.
func table() decl.Table {
	return decl.Table{Stem: tableStem, Cols: []decl.Column{
		// seq is the relay order: first written, first relayed.
		decl.Serial("seq"),
		// id is the entry's ID and the default idempotency key.
		decl.Col("id", decl.ID),
		decl.Col("workflow", decl.Name),
		decl.Null("payload", decl.Blob),
		decl.Col("labels", decl.Text),
		// idem is the job's own idempotency key; NULL when it had none.
		decl.Null("idem", decl.Name),
		decl.Col("priority", decl.Int),
		// run_at is Job.RunAt (0: now), passed on to the target.
		decl.Col("run_at", decl.Int),
		// status is statusPending or statusDead.
		decl.Col("status", decl.Short),
		// attempts counts failed enqueues.
		decl.Col("attempts", decl.Int),
		// due is when the entry may be claimed (after a failure: its backoff).
		decl.Col("due", decl.Int),
		decl.Null("lease_token", decl.ID),
		decl.Col("lease_until", decl.Int),
		decl.Col("created_at", decl.Int),
		decl.Null("last_err", decl.Text),
	}, Uniques: [][]string{decl.Keys("id")}, Indexes: []decl.Index{
		decl.Ix("claim", "status", "due"), decl.Ix("lease", "lease_token"),
	}}
}

// ownerName is the outbox's owner in the auto-mode ledger: MigrationOwner,
// ending in "@<schema>.<prefix>" under WithSchema and "@<prefix>" under a
// non-default prefix, as sqlstore's owners do.
func (o *Outbox) ownerName() string {
	switch {
	case o.schema != "":
		return MigrationOwner + "@" + o.schema + "." + o.prefix
	case o.prefix != defaultTablePrefix:
		return MigrationOwner + "@" + o.prefix
	}
	return MigrationOwner
}

// Contribution is the outbox table as a contrib/migrate contribution, for
// an application's one migrate.Auto call.
//
//ds:def id=outbox-outbox-contribution-z3m8rk2v owner=@khanakia stability=stable
func (o *Outbox) Contribution() migrate.Contribution {
	b := decl.Builder{Engine: o.engine, Schema: o.schema, Prefix: o.prefix}
	return migrate.Contribution{Owner: o.ownerName(), Generation: Generation, Tables: []migrate.Table{b.Build(table())}}
}

// LegacyLedger is the outbox's entry in Config.Legacy: the row 001_outbox
// recorded in <prefix>migrations (where the numbered release kept it, on
// the search path), checked once against its script and adopted as a
// baseline row under the outbox's owner. Its Lock is the migration lock as
// the releases before this one took it (server-wide on MySQL), unless
// WithoutLegacyMigrationLock, so they and this one exclude each other.
//
//ds:def id=outbox-outbox-legacyledger-q6w2hn8d owner=@khanakia stability=stable
func (o *Outbox) LegacyLedger() migrate.LegacyLedger {
	from, to := o.owner(), o.ownerName()
	known := o.migrations()
	for i := range known {
		known[i].Owner = to
	}
	return migrate.LegacyLedger{Table: o.prefix + ledgerStem, Owner: to, Known: known, Lock: decl.LegacyLock(o.lockKey(), o.noLegacyLock),
		Complete: decl.LegacyCompletion(from, o.schema),
		Translate: func(r migrate.LegacyRow) (migrate.LegacyRow, error) {
			if r.Owner == from {
				r.Owner = to
			}
			return r, nil
		}}
}

// MigrateConfig is the migrate.Config Migrate runs Auto with: the ledger
// <prefix>sqlb_migrations (in the outbox's schema under WithSchema, beside
// its table), under the lock sqlstore and every outbox release take
// (<prefix>migrate, schema-qualified under WithSchema; on MySQL qualified
// by the connection's database, so two databases on one server never wait
// on each other), and LegacyLedger.
//
//ds:def id=outbox-outbox-migrateconfig-v9k4xp7c owner=@khanakia stability=stable
func (o *Outbox) MigrateConfig() migrate.Config {
	return migrate.Config{Dialect: o.d, Newer: migrate.NewerRefuse,
		Ledger: migrate.LedgerConfig{Schema: o.schema, Table: o.prefix + migrate.DefaultLedgerTable, Lock: decl.LedgerLock(o.engine, o.lockKey())},
		Legacy: []migrate.LegacyLedger{o.LegacyLedger()}}
}

// lockKey is the migration lock's name every release has taken, sqlstore's
// for the same prefix: <prefix>migrate, schema-qualified under WithSchema.
func (o *Outbox) lockKey() string {
	if o.schema != "" {
		return o.schema + "." + o.prefix + lockStem
	}
	return o.prefix + lockStem
}

// Migrate brings the outbox table to this code's declaration with
// migrate.Auto over Contribution and MigrateConfig, under the migration
// lock, so concurrent calls are safe. It adopts the row the numbered
// release recorded, refuses a database a newer release migrated
// (ErrSchemaTooNew) and never drops anything. Write and relays never
// migrate: running it is the deploy's decision.
//
//ds:def id=outbox-outbox-migrate-dkanysjn owner=@khanakia stability=stable
func (o *Outbox) Migrate(ctx context.Context) error {
	if _, err := migrate.Auto(ctx, o.db, o.MigrateConfig(), o.Contribution()); err != nil {
		if errors.Is(err, migrate.ErrNewerDatabase) || errors.Is(err, migrate.ErrUnknownMigration) {
			return fmt.Errorf("%w: %w; upgrade this client", ErrSchemaTooNew, err)
		}
		return fmt.Errorf("outbox: migrate: %w", err)
	}
	return nil
}

// InstallScript is the DDL that creates the outbox table on an empty
// database, for dialect d and the table options among opts
// (WithTablePrefix, WithSchema), rendered from the declaration by
// migrate.Install, for teams whose DDL goes through their own pipeline.
// Write and relays never read the ledger, so a table applied this way works
// as is, and a later Migrate only records it.
//
//ds:def id=outbox-installscript-b8n2kt4r owner=@khanakia stability=stable
func InstallScript(d sqlb.Dialect, opts ...Option) (ddl.Script, error) {
	o, err := build(nil, d, opts)
	if err != nil {
		return nil, err
	}
	return migrate.Install(o.Contribution())
}
