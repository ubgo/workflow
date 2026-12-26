package outbox

import (
	"testing"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
)

// TestMigrateLocks pins that the outbox takes sqlstore's locks for the same
// prefix: the ledger's per database on MySQL and as every release took it
// on Postgres and SQLite, and in LegacyLedger the name the releases before
// this one took, which WithoutLegacyMigrationLock drops.
func TestMigrateLocks(t *testing.T) {
	plain := migrate.LockConfig{Name: "wf_migrate"}
	cases := []struct {
		name         string
		d            sqlb.Dialect
		opts         []Option
		ledger, past migrate.LockConfig
	}{
		{"mysql", sqlb.MySQLDialect{}, nil, migrate.LockConfig{Locker: migrate.MySQLNamedLock{Name: "wf_migrate", PerDatabase: true}}, plain},
		{"mysql without the legacy lock", sqlb.MySQLDialect{}, []Option{WithoutLegacyMigrationLock()},
			migrate.LockConfig{Locker: migrate.MySQLNamedLock{Name: "wf_migrate", PerDatabase: true}}, migrate.LockConfig{}},
		{"postgres under a schema", sqlb.PostgresDialect{}, []Option{WithSchema("jobs")}, migrate.LockConfig{Name: "jobs.wf_migrate"}, migrate.LockConfig{Name: "jobs.wf_migrate"}},
		{"sqlite", sqlb.SQLiteDialect{}, nil, plain, plain},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o, err := build(nil, tc.d, tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			cfg := o.MigrateConfig()
			if cfg.Ledger.Lock != tc.ledger {
				t.Errorf("ledger lock %+v, want %+v", cfg.Ledger.Lock, tc.ledger)
			}
			if len(cfg.Legacy) != 1 || cfg.Legacy[0].Lock != tc.past {
				t.Errorf("legacy %+v, want one entry locking %+v", cfg.Legacy, tc.past)
			}
		})
	}
}
