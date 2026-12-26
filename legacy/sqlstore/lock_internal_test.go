package sqlstore

import (
	"testing"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
)

// TestMigrateLocks pins the locks a run takes on each engine: the ledger's
// (per database on MySQL, the name every release took on Postgres and
// SQLite) and, in every LegacyLedgers entry, the name the releases before
// this one took, which WithoutLegacyMigrationLock drops. The MySQL
// behaviour each of these stands for is executed in enginetest
// (TestMigrate_MySQL*).
func TestMigrateLocks(t *testing.T) {
	perDatabase := migrate.LockConfig{Locker: migrate.MySQLNamedLock{Name: "wf_migrate", PerDatabase: true}}
	plain := migrate.LockConfig{Name: "wf_migrate"}
	cases := []struct {
		name         string
		d            sqlb.Dialect
		opts         []Option
		ledger, past migrate.LockConfig
	}{
		{"mysql", sqlb.MySQLDialect{}, nil, perDatabase, plain},
		{"mysql without the legacy lock", sqlb.MySQLDialect{}, []Option{WithoutLegacyMigrationLock()}, perDatabase, migrate.LockConfig{}},
		{"mysql under a prefix", sqlb.MySQLDialect{}, []Option{WithTablePrefix("jobs_")},
			migrate.LockConfig{Locker: migrate.MySQLNamedLock{Name: "jobs_migrate", PerDatabase: true}}, migrate.LockConfig{Name: "jobs_migrate"}},
		{"postgres", sqlb.PostgresDialect{}, nil, plain, plain},
		{"postgres under a schema", sqlb.PostgresDialect{}, []Option{WithSchema("jobs")}, migrate.LockConfig{Name: "jobs.wf_migrate"}, migrate.LockConfig{Name: "jobs.wf_migrate"}},
		{"postgres without the legacy lock", sqlb.PostgresDialect{}, []Option{WithoutLegacyMigrationLock()}, plain, migrate.LockConfig{}},
		{"sqlite", sqlb.SQLiteDialect{}, nil, plain, plain},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := build(nil, tc.d, tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			cfg := c.MigrateConfig()
			if cfg.Ledger.Lock != tc.ledger {
				t.Errorf("ledger lock %+v, want %+v", cfg.Ledger.Lock, tc.ledger)
			}
			if len(cfg.Legacy) == 0 {
				t.Fatal("no legacy ledgers")
			}
			for _, l := range cfg.Legacy {
				if l.Lock != tc.past {
					t.Errorf("%s: legacy lock %+v, want %+v", l.Owner, l.Lock, tc.past)
				}
			}
			// A store migrating alone takes the same two locks.
			u := &UniqueStore{st: c.st}
			if l := u.LegacyLedger(); l.Lock != tc.past {
				t.Errorf("UniqueStore: legacy lock %+v, want %+v", l.Lock, tc.past)
			}
		})
	}
}
