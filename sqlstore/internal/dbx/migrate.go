package dbx

import (
	"github.com/ubgo/sqlb"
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
			Lock:   db.ledgerLock(lock),
		},
		Newer: migrate.NewerRefuse,
	}
}

// ledgerLock is the lock of the ledger under the name key. On Postgres and
// SQLite such a lock belongs to one database. On MySQL it belongs to the whole
// server, so its name holds the database too: without it, two databases of one
// server would wait for each other's migrations.
func (db DB) ledgerLock(key string) migrate.LockConfig {
	if db.Engine == sqlb.DialectMySQL { // not supported yet: sqlstore.Open refuses it
		return migrate.LockConfig{Locker: migrate.MySQLNamedLock{Name: key, PerDatabase: true}}
	}
	return migrate.LockConfig{Name: key}
}
