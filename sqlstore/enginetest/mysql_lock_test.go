package enginetest

// The migration lock on MySQL, where GET_LOCK's names belong to the server:
// two databases on one server migrate at once, and a release from before
// the per-database lock still excludes this one during a rolling deploy.
// Each test holds the locks a run part-way holds and then runs Auto with
// every lock tried once (migrate.LockNoWait); none races for a lock.

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/ubgo/sqlb"
	drivermysql "github.com/ubgo/sqlb/contrib/driver-mysql"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow/sqlstore"
)

// mysqlServer is the MySQL test DSN; the test skips without one.
func mysqlServer(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv(envMySQLDSN)
	if dsn == "" {
		t.Skipf("%s unset: MySQL lock cases skipped (run task test:mysql)", envMySQLDSN)
	}
	return dsn
}

// mysqlDatabase creates a fresh database of its own on dsn's server and
// returns a pool in it; t's cleanup drops it.
func mysqlDatabase(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	admin, err := drivermysql.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close() }()
	name := "wflock_" + randHex(6)
	if _, err := admin.Exec("CREATE DATABASE `" + name + "`"); err != nil {
		t.Fatalf("create database: %v", err)
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DBName = name
	db, err := drivermysql.Open(cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Close()
		if a, err := drivermysql.Open(dsn); err == nil {
			_, _ = a.Exec("DROP DATABASE IF EXISTS `" + name + "`")
			_ = a.Close()
		}
	})
	return db
}

// mysqlClient is a client on db, unmigrated and never started.
func mysqlClient(t *testing.T, db *sql.DB, opts ...sqlstore.Option) *sqlstore.Client {
	t.Helper()
	c, err := sqlstore.New(db, sqlb.MySQLDialect{}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// noWait is cfg with every lock a run takes, the ledger's and each legacy
// entry's, tried once.
func noWait(cfg migrate.Config) migrate.Config {
	if m, ok := cfg.Ledger.Lock.Locker.(migrate.MySQLNamedLock); ok {
		m.Wait = migrate.LockNoWait
		cfg.Ledger.Lock.Locker = m
	} else {
		cfg.Ledger.Lock.Wait = migrate.LockNoWait
	}
	legacy := make([]migrate.LegacyLedger, len(cfg.Legacy))
	for i, l := range cfg.Legacy {
		if l.Lock != (migrate.LockConfig{}) {
			l.Lock.Wait = migrate.LockNoWait
		}
		legacy[i] = l
	}
	cfg.Legacy = legacy
	return cfg
}

// holdRunLocks takes, on one connection of db, every lock a run of cfg
// takes, in the run's order (the ledger's, then the legacy entries' once
// each), as a run of cfg part-way holds them; the returned func releases
// them.
func holdRunLocks(t *testing.T, db *sql.DB, cfg migrate.Config) func() {
	t.Helper()
	locks := []migrate.Locker{cfg.Ledger.Lock.Locker}
	if locks[0] == nil {
		l, err := migrate.NewLock(cfg.Dialect, cfg.Ledger.Lock)
		if err != nil {
			t.Fatal(err)
		}
		locks[0] = l
	}
	seen := map[migrate.LockConfig]bool{}
	for _, f := range cfg.Legacy {
		if f.Lock == (migrate.LockConfig{}) || seen[f.Lock] {
			continue
		}
		seen[f.Lock] = true
		l, err := migrate.NewLock(cfg.Dialect, f.Lock)
		if err != nil {
			t.Fatal(err)
		}
		locks = append(locks, l)
	}
	return holdLocks(t, db, locks...)
}

// holdLocks takes locks on one connection of db and returns their release.
func holdLocks(t *testing.T, db *sql.DB, locks ...migrate.Locker) func() {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range locks {
		if err := l.Lock(ctx, conn); err != nil {
			t.Fatalf("hold %+v: %v", l, err)
		}
	}
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		for i := len(locks) - 1; i >= 0; i-- {
			if err := locks[i].Unlock(ctx, conn); err != nil {
				t.Errorf("release %+v: %v", locks[i], err)
			}
		}
		_ = conn.Close()
	}
	t.Cleanup(release)
	return release
}

// migrateNoWait runs Auto as c.Migrate does, every lock tried once.
func migrateNoWait(c *sqlstore.Client, db *sql.DB) error {
	_, err := migrate.Auto(context.Background(), db, noWait(c.MigrateConfig()), c.Contributions()...)
	return err
}

// ledgerRows counts db's wf_sqlb_migrations rows, 0 when it has no ledger.
func ledgerRows(t *testing.T, db *sql.DB) int {
	t.Helper()
	var tables int
	if err := db.QueryRow("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'wf_sqlb_migrations'").Scan(&tables); err != nil {
		t.Fatal(err)
	}
	if tables == 0 {
		return 0
	}
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM `wf_sqlb_migrations`").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestMigrate_MySQLTwoDatabasesAtOnce: two applications on one MySQL
// server, each in a database of its own with the default prefix, so both
// lock the name wf_migrate. While a run in database a holds its locks, a
// run in database b applies with no wait, because the ledger's lock is
// qualified by the database; a second run in a is ErrLocked, so one
// database's runs still exclude each other. With the lock older releases
// took still taken (the default), the two databases meet on that
// server-wide name, which is what WithoutLegacyMigrationLock is for.
func TestMigrate_MySQLTwoDatabasesAtOnce(t *testing.T) {
	dsn := mysqlServer(t)
	t.Run("without the legacy lock", func(t *testing.T) {
		dbA, dbB := mysqlDatabase(t, dsn), mysqlDatabase(t, dsn)
		a := mysqlClient(t, dbA, sqlstore.WithoutLegacyMigrationLock())
		b := mysqlClient(t, dbB, sqlstore.WithoutLegacyMigrationLock())
		release := holdRunLocks(t, dbA, a.MigrateConfig())
		if err := migrateNoWait(b, dbB); err != nil {
			t.Fatalf("database b while a run in a holds its lock: %v", err)
		}
		if n := ledgerRows(t, dbB); n == 0 {
			t.Fatal("database b: no ledger rows after its run")
		}
		if err := migrateNoWait(a, dbA); !errors.Is(err, migrate.ErrLocked) {
			t.Fatalf("a second run in database a: %v, want ErrLocked", err)
		}
		release()
		if err := migrateNoWait(a, dbA); err != nil {
			t.Fatalf("database a after its lock was released: %v", err)
		}
	})
	t.Run("with the legacy lock", func(t *testing.T) {
		dbA, dbB := mysqlDatabase(t, dsn), mysqlDatabase(t, dsn)
		a, b := mysqlClient(t, dbA), mysqlClient(t, dbB)
		holdRunLocks(t, dbA, a.MigrateConfig())
		if err := migrateNoWait(b, dbB); !errors.Is(err, migrate.ErrLocked) {
			t.Fatalf("database b while a holds the server-wide wf_migrate: %v, want ErrLocked", err)
		}
	})
}

// TestMigrate_MySQLAnOlderReleaseExcludes: every release up to v0.2.8
// locked its migrations with GET_LOCK('wf_migrate'), the server's name (the
// numbered releases through migrate.EngineLock, v0.2.8 through a LockConfig
// Name, which build the same lock). On a fresh database, where such a
// release and this one would create the same tables, a run of this release
// while an older one holds that name is ErrLocked with nothing applied, and
// an older release starting while this one runs cannot take it.
// WithoutLegacyMigrationLock is what stops it being taken.
func TestMigrate_MySQLAnOlderReleaseExcludes(t *testing.T) {
	dsn := mysqlServer(t)
	db := mysqlDatabase(t, dsn)
	older := migrate.EngineLock(sqlb.MySQLDialect{}, "wf_migrate")
	release := holdLocks(t, db, older)
	if err := migrateNoWait(mysqlClient(t, db), db); !errors.Is(err, migrate.ErrLocked) {
		t.Fatalf("while an older release holds wf_migrate: %v, want ErrLocked", err)
	}
	if n := ledgerRows(t, db); n != 0 {
		t.Fatalf("%d ledger rows written while an older release held its lock", n)
	}
	release()

	// This release mid-run: the older release's lock is not to be had.
	c := mysqlClient(t, db)
	release = holdRunLocks(t, db, c.MigrateConfig())
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := (migrate.MySQLNamedLock{Name: "wf_migrate", Wait: migrate.LockNoWait}).Lock(context.Background(), conn); !errors.Is(err, migrate.ErrLocked) {
		t.Fatalf("an older release's lock while this release runs: %v, want ErrLocked", err)
	}
	release()

	// The option drops the older releases' name: the run applies beside it.
	holdLocks(t, db, older)
	if err := migrateNoWait(mysqlClient(t, db, sqlstore.WithoutLegacyMigrationLock()), db); err != nil {
		t.Fatalf("WithoutLegacyMigrationLock while an older release holds wf_migrate: %v", err)
	}
	if n := ledgerRows(t, db); n == 0 {
		t.Fatal("no ledger rows after the run")
	}
}
