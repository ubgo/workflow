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

// MigrationOwner is the outbox's owner in the ledger, beside sqlstore's
// own, so the two keep separate histories in one ledger table.
const MigrationOwner = "ubgo/workflow/sqlstore/outbox/v3"

// Generation is the generation of the declared table. Raise it with every
// change to it once a release is tagged.
const Generation = 1

// ErrSchemaTooNew is returned by Migrate for a database a newer release
// migrated.
var ErrSchemaTooNew = migrate.ErrNewerDatabase

// Contribution is the outbox table for an application's one migrate.Auto
// call.
func (o *Outbox) Contribution() migrate.Contribution {
	return migrate.Contribution{
		Owner:      o.base.Owner(MigrationOwner, sqlstore.DefaultTablePrefix),
		Generation: Generation,
		Tables:     decl.Build(o.base, table()),
	}
}

// MigrateConfig is the migrate.Config Migrate runs with: the ledger and the
// lock sqlstore takes for the same prefix and schema (<prefix>migrations,
// <prefix>migrate), so a store and its outbox never migrate at once.
func (o *Outbox) MigrateConfig() migrate.Config { return o.base.MigrateConfig() }

// Migrate brings the outbox table to this release's declaration under the
// migration lock, so concurrent calls are safe. It never drops anything and
// refuses with ErrSchemaTooNew a database a newer release migrated. Write
// and relays never migrate: running it is the deploy's decision.
func (o *Outbox) Migrate(ctx context.Context) error {
	if _, err := migrate.Auto(ctx, o.db, o.MigrateConfig(), o.Contribution()); err != nil {
		return fmt.Errorf("outbox: migrate: %w", err)
	}
	return nil
}

// InstallScript is the DDL that creates the outbox table on an empty
// database, for dialect d and the table options among opts, for teams
// whose DDL goes through their own pipeline. A later Migrate only records
// it.
func InstallScript(d sqlb.Dialect, opts ...Option) (ddl.Script, error) {
	o, err := build(nil, d, opts)
	if err != nil {
		return nil, err
	}
	return migrate.Install(o.Contribution())
}
