package sqlstore

import (
	"context"
	"fmt"

	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// MigrationOwner is the owner of the store's tables in the ledger of migrations. Under
// another prefix than the default the recorded name ends in "@<prefix>", under a schema
// in "@<schema>.<prefix>", so two stores in one database share no row of a ledger.
const MigrationOwner = "ubgo/workflow/sqlstore/v3"

// Generation counts the changes of the declared tables, for the ledger of migrations.
const Generation = 1

// Raise Generation with each change of the tables once a release is tagged.

// ErrSchemaTooNew is returned by Migrate when a newer release has migrated the
// database. Deploy that release or a newer one.
var ErrSchemaTooNew = migrate.ErrNewerDatabase

// Contribution is the store's tables for an app that calls migrate.Auto itself, once for
// all its tables.
func (s *Store) Contribution() migrate.Contribution {
	return migrate.Contribution{
		Owner:      s.base.Owner(MigrationOwner, DefaultTablePrefix),
		Generation: Generation,
		Tables:     decl.Build(s.base, tables()...),
	}
}

// MigrateConfig is what Migrate gives migrate.Auto: the ledger <prefix>migrations and the
// lock <prefix>migrate.
func (s *Store) MigrateConfig() migrate.Config { return s.base.MigrateConfig() }

// Migrate creates the tables, or brings them to this release's form. Several processes may
// call it at once. It drops nothing, and nothing else migrates: call it when you deploy,
// before a worker starts. A database that a newer release has migrated is
// ErrSchemaTooNew.
func (s *Store) Migrate(ctx context.Context) error {
	if _, err := migrate.Auto(ctx, s.db, s.MigrateConfig(), s.Contribution()); err != nil {
		return fmt.Errorf("sqlstore: migrate: %w", s.base.MigrateError(err))
	}
	q := s.sql("INSERT INTO {meta} (id, n) VALUES (1, 0) ON CONFLICT (id) DO NOTHING")
	err := s.base.Single(ctx, s.db, func(ctx context.Context, db dbx.Conn) error {
		_, err := db.ExecContext(ctx, q)
		return err
	})
	if err != nil {
		return fmt.Errorf("sqlstore: migrate: %w", err)
	}
	return nil
}
