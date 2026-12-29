package sqlstore

import (
	"context"
	"fmt"

	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// MigrationOwner is the owner of every table of this store in its ledger.
// Under WithSchema, or a table prefix other than the default, the recorded
// owner ends in "@<instance>", so two stores in one database never share
// ledger rows.
const MigrationOwner = "ubgo/workflow/sqlstore/v3"

// Generation is the generation of the declared tables. Raise it with every
// change to them once a release is tagged.
const Generation = 1

// ErrSchemaTooNew is returned by Migrate for a database a newer release
// migrated.
var ErrSchemaTooNew = migrate.ErrNewerDatabase

// ledgerStem names the ledger, <prefix>migrations: a ledger of this store's
// own, never v0.2's.
const ledgerStem = "migrations"

// Contribution is the store's tables for an application's one migrate.Auto
// call; Migrate is that call for an app that uses this store alone.
func (s *Store) Contribution() migrate.Contribution {
	return migrate.Contribution{Owner: MigrationOwner + s.instanceSuffix(), Generation: Generation, Tables: s.builder().Builds(tables())}
}

// MigrateConfig is the migrate.Config Migrate runs with: the store's own
// ledger, under the store's own lock.
func (s *Store) MigrateConfig() migrate.Config {
	lock := s.prefix + "migrate"
	if s.schema != "" {
		lock = s.schema + "." + lock
	}
	return migrate.Config{
		Dialect: s.d,
		Ledger:  migrate.LedgerConfig{Schema: s.schema, Table: s.prefix + ledgerStem, Lock: decl.LedgerLock(s.engine, lock)},
		Newer:   migrate.NewerRefuse,
	}
}

// instanceSuffix is "@<schema>.<prefix>" under WithSchema, "@<prefix>" for
// a prefix other than the default, else empty.
func (s *Store) instanceSuffix() string {
	switch {
	case s.schema != "":
		return "@" + s.schema + "." + s.prefix
	case s.prefix != DefaultTablePrefix:
		return "@" + s.prefix
	}
	return ""
}

// Migrate brings the database to this release's tables: on a fresh one it
// creates every table, on one this release made it changes nothing. Every
// change commits with its ledger row under the migration lock, so several
// processes may call it at once. It never drops anything and refuses with
// ErrSchemaTooNew a database a newer release migrated. Nothing else
// migrates: running it is the deploy's decision.
func (s *Store) Migrate(ctx context.Context) error {
	if _, err := migrate.Auto(ctx, s.db, s.MigrateConfig(), s.Contribution()); err != nil {
		return fmt.Errorf("sqlstore: migrate: %w", err)
	}
	q := s.sql("INSERT INTO " + s.name(tblMeta) + " (id, n) VALUES (1, 0) ON CONFLICT (id) DO NOTHING")
	if _, err := s.db.ExecContext(s.whole(ctx), q); err != nil {
		return fmt.Errorf("sqlstore: migrate: %w", err)
	}
	return nil
}
