package outbox

import (
	"context"
	"fmt"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/ddl"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// MigrationOwner is the owner of the outbox's table in the ledger of migrations. It is
// another one than the store's, so the two may share a ledger. Under another prefix
// than the default the recorded name ends in "@<prefix>", under a schema in
// "@<schema>.<prefix>".
const MigrationOwner = "ubgo/workflow/sqlstore/outbox/v3"

// Generation counts the changes of the declared table, for the ledger of migrations.
const Generation = 1

// Raise Generation with each change of the table once a release is tagged.

// ErrSchemaTooNew is returned by Migrate when a newer release has migrated the
// database. Deploy that release or a newer one.
var ErrSchemaTooNew = migrate.ErrNewerDatabase

// Contribution is the outbox's table for an app that calls migrate.Auto itself, once for
// all its tables.
func (o *Outbox) Contribution() migrate.Contribution {
	return migrate.Contribution{
		Owner:      o.base.Owner(MigrationOwner, sqlstore.DefaultTablePrefix),
		Generation: Generation,
		Tables:     decl.Build(o.base, table()),
	}
}

// MigrateConfig is what Migrate gives migrate.Auto: the ledger <prefix>migrations and
// the lock <prefix>migrate, both the store's own when it has the same prefix and
// schema, so the two never migrate at the same time.
func (o *Outbox) MigrateConfig() migrate.Config { return o.base.MigrateConfig() }

// Migrate creates the table, or brings it to this release's form. Several processes may
// call it at once. It drops nothing, and nothing else migrates: call it when you
// deploy, before the first Write. A database that a newer release has migrated is
// ErrSchemaTooNew.
func (o *Outbox) Migrate(ctx context.Context) error {
	if _, err := migrate.Auto(ctx, o.db, o.MigrateConfig(), o.Contribution()); err != nil {
		return fmt.Errorf("outbox: migrate: %w", o.base.MigrateError(err))
	}
	return nil
}

// InstallScript is the SQL that creates the table in an empty database, for a team that
// applies its SQL by other means. Of opts it reads WithTablePrefix and WithSchema. A
// later Migrate finds the table there and only records it.
func InstallScript(d sqlb.Dialect, opts ...Option) (ddl.Script, error) {
	o, err := build(nil, d, opts)
	if err != nil {
		return nil, err
	}
	return migrate.Install(o.Contribution())
}
