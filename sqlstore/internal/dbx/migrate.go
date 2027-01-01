package dbx

import (
	"errors"
	"fmt"

	"github.com/ubgo/sqlb/contrib/migrate"
)

// Owner is the name owner's tables have in the ledger. Two stores in one
// database share no row of it: under a schema the name ends in
// "@<schema>.<prefix>", and under a prefix other than defaultPrefix in
// "@<prefix>".
func (db DB) Owner(owner, defaultPrefix string) string {
	switch {
	case db.Schema != "":
		return owner + "@" + db.Schema + "." + db.Prefix
	case db.Prefix != defaultPrefix:
		return owner + "@" + db.Prefix
	}
	return owner
}

// MigrateConfig is what a migration runs with: the ledger <prefix>migrations and
// the lock <prefix>migrate, both in the schema when there is one. A store and an
// outbox with the same prefix and schema share the two, so they never migrate at
// the same time.
func (db DB) MigrateConfig() migrate.Config {
	lock := db.Prefix + "migrate"
	if db.Schema != "" {
		lock = db.Schema + "." + lock
	}
	return migrate.Config{
		Dialect: db.Dialect,
		Ledger: migrate.LedgerConfig{
			Schema: db.Schema,
			Table:  db.Prefix + "migrations",
			Lock:   migrate.LockConfig{Name: lock},
		},
		Newer: migrate.NewerRefuse,
	}
}

// MigrateError is err, what migrate.Auto returned for tables of db, with the table prefix
// when the plan was refused. Two stores whose prefixes are nearly alike want tables or
// indexes of one name, and the refusal names only those.
func (db DB) MigrateError(err error) error {
	if !errors.Is(err, migrate.ErrRefused) {
		return err
	}
	return fmt.Errorf("the table prefix is %q, and when another store in this database has one that is nearly the same, "+
		"take another (WithTablePrefix): %w", db.Prefix, err)
}
