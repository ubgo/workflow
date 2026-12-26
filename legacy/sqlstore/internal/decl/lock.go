package decl

import (
	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
)

// LedgerLock is the lock of the auto-mode ledger whose migrations every
// release has serialised under key (<prefix>migrate, schema-qualified under
// WithSchema), for sqlb.DialectName engine. sqlstore and its outbox both
// take it, so two of their runs on one prefix exclude each other.
//
// On Postgres and SQLite it is key as every release took it, an advisory
// key or the lock table key_lock, each already the database's own. On
// MySQL GET_LOCK's names belong to the server, so key alone made two
// databases on one server wait on each other's migrations, and a bounded
// wait failed because of another database's run; the lock is key qualified
// by the connection's database (migrate.MySQLNamedLock.PerDatabase), which
// is where the unqualified ledger lives (WithSchema is Postgres only).
// The name the releases before took is LegacyLock's.
func LedgerLock(engine, key string) migrate.LockConfig {
	if engine == sqlb.DialectMySQL {
		return migrate.LockConfig{Locker: migrate.MySQLNamedLock{Name: key, PerDatabase: true}}
	}
	return migrate.LockConfig{Name: key}
}

// LegacyLock is the lock every release before the per-database MySQL lock
// took for key, numbered and auto mode alike: key as it is, on MySQL the
// server's name. Set as each LegacyLedger's Lock, every run also takes it,
// after LedgerLock, so a worker of such a release starting during a rolling
// deploy still waits for this one and this one for it. On Postgres and
// SQLite it is the same lock as LedgerLock and is taken once. While it is
// taken, two MySQL databases on one server still serialise on it; off is
// zero, for a deployment where no such release can start any more.
func LegacyLock(key string, off bool) migrate.LockConfig {
	if off {
		return migrate.LockConfig{}
	}
	return migrate.LockConfig{Name: key}
}
