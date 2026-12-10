package enginetest

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/ddl"
	"github.com/ubgo/sqlb/mysql"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow/sqlstore"
)

// futureTable is a table a newer release of sqlstore declares and this one
// does not: one key column, on e's engine.
func futureTable(e engine, name string) migrate.Table {
	t := sqlb.Table{Name: name}
	id := sqlb.Col[int64](t, "id")
	cols := []ddl.ColumnSpec{ddl.Column(id).NotNull()}
	switch e.name {
	case "postgres":
		return pg.CreateTable(t).Columns(cols).Clause(pg.PrimaryKey(id))
	case "mysql":
		return mysql.CreateTable(t).Columns(cols).Clause(mysql.PrimaryKey(id))
	}
	return sqlite.CreateTable(t).Columns(cols).Clause(sqlite.PrimaryKey(id))
}

// migrateNewer migrates the database as a newer release would: the queue's
// and UniqueStore's owners one generation past this release's, each with a table more.
func migrateNewer(t *testing.T, e engine, db *sql.DB, prefix string) {
	t.Helper()
	c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	cs := c.Contributions()
	cs[0].Generation, cs[0].Tables = sqlstore.Generation+1, append(cs[0].Tables, futureTable(e, prefix+"future_queue"))
	cs[1].Generation, cs[1].Tables = sqlstore.Generation+1, append(cs[1].Tables, futureTable(e, prefix+"future_unique"))
	if _, err := migrate.Auto(context.Background(), db, c.MigrateConfig(), cs...); err != nil {
		t.Fatalf("the newer release's migrate: %v", err)
	}
	t.Cleanup(func() {
		for _, n := range []string{"future_queue", "future_unique"} {
			_, _ = db.Exec("DROP TABLE IF EXISTS " + e.dialect.QuoteIdent(prefix+n))
		}
	})
}

// TestNewerSchemaStatusAndStart pins WithNewerSchema (#14) in auto mode:
// MigrationStatus names what a newer release recorded; without the option
// Migrate and Start refuse; with it Migrate applies nothing and returns
// nil, a store's Migrate too, and Start starts.
func TestNewerSchemaStatusAndStart(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			newClient(t, e, db, prefix)

			plain, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			st, err := plain.MigrationStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !st.Current() || len(st.Applied) == 0 {
				t.Fatalf("a current ledger: %+v", st)
			}

			migrateNewer(t, e, db, prefix)
			st, err = plain.MigrationStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !st.Newer() || len(st.Pending) != 0 || len(st.Changed) != 0 {
				t.Fatalf("a newer ledger: %+v", st)
			}

			// Without the option: refused.
			var tooNew *sqlstore.SchemaTooNewError
			if err := plain.Migrate(ctx); !errors.As(err, &tooNew) || len(tooNew.Unknown) == 0 || !errors.Is(err, migrate.ErrNewerDatabase) {
				t.Fatalf("Migrate without the option: %v, want a SchemaTooNewError wrapping migrate.ErrNewerDatabase", err)
			}
			if err := plain.Start(ctx); !errors.Is(err, sqlstore.ErrSchemaTooNew) {
				plain.Stop()
				t.Fatalf("Start without the option: %v, want ErrSchemaTooNew", err)
			}

			// With it: nothing applied, Start starts.
			before := countRows(t, e, db, prefix+"sqlb_migrations")
			c := newClient(t, e, db, prefix, sqlstore.WithNewerSchema())
			if err := c.Migrate(ctx); err != nil {
				t.Fatalf("Migrate with the option: %v", err)
			}
			u, err := sqlstore.NewUniqueStore(db, e.dialect, sqlstore.WithTablePrefix(prefix), sqlstore.WithNewerSchema())
			if err != nil {
				t.Fatal(err)
			}
			if err := u.Migrate(ctx); err != nil {
				t.Fatalf("a store's Migrate with the option: %v", err)
			}
			if after := countRows(t, e, db, prefix+"sqlb_migrations"); after != before {
				t.Fatalf("the ledger went from %d to %d rows: something was applied to a newer schema", before, after)
			}
			startWith(t, c)
		})
	}
}

// TestNewerSchemaWithABreakingChangeIsRefused pins the limit of the option:
// a newer release that recorded a breaking change (a rename, a drop) is one
// this code cannot run beside, and is refused with Missing named.
func TestNewerSchemaWithABreakingChangeIsRefused(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			newClient(t, e, db, prefix)
			migrateNewer(t, e, db, prefix)
			q := e.dialect.QuoteIdent
			var seq int64
			if err := db.QueryRow("SELECT MAX(" + q("seq") + ") FROM " + q(prefix+"sqlb_migrations")).Scan(&seq); err != nil {
				t.Fatal(err)
			}
			ins := "INSERT INTO " + q(prefix+"sqlb_migrations") + " (" + q("owner") + ", " + q("name") + ", " + q("checksum") + ", " + q("applied_at") + ", " +
				q("seq") + ", " + q("kind") + ", " + q("generation") + ", " + q("effect") + ", " + q("detail") + ") VALUES ('" + ownerFor(sqlstore.MigrationOwner, prefix) +
				"', 'change/999', 'x', '2027-01-01T00:00:00Z', 999, 'change', 3, 'breaking', 'table runs column err: rename to error')"
			if _, err := db.Exec(ins); err != nil {
				t.Fatal(err)
			}
			c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix), sqlstore.WithNewerSchema())
			if err != nil {
				t.Fatal(err)
			}
			var tooNew *sqlstore.SchemaTooNewError
			if err := c.Migrate(ctx); !errors.As(err, &tooNew) || len(tooNew.Missing) != 1 || tooNew.Missing[0] != "change/999" {
				t.Fatalf("Migrate beside a breaking change: %v, want a SchemaTooNewError with Missing change/999", err)
			}
			if err := c.Start(ctx); !errors.As(err, &tooNew) || len(tooNew.Missing) != 1 {
				c.Stop()
				t.Fatalf("Start beside a breaking change: %v", err)
			}
		})
	}
}

// TestMigrationLedgerOfTheApplication pins WithMigrationLedger: an
// application runs one migrate.Auto over the store's Contributions on a
// ledger of its own ("<prefix>app_ledger"); a client with the option reads
// that ledger, so its status is current there and Start refuses once a newer
// release moved it on, while a client without the option reads
// <prefix>sqlb_migrations, which nobody wrote, and sees nothing newer.
func TestMigrationLedgerOfTheApplication(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			ledger := prefix + "app_ledger"
			c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix), sqlstore.WithMigrationLedger(ledger))
			if err != nil {
				t.Fatal(err)
			}
			cfg := c.MigrateConfig()
			if cfg.Ledger.Table != ledger {
				t.Fatalf("MigrateConfig ledger %q, want %q", cfg.Ledger.Table, ledger)
			}
			cfg.Legacy, cfg.NoHistory = nil, true // an application with no numbered history
			if _, err := migrate.Auto(ctx, db, cfg, c.Contributions()...); err != nil {
				t.Fatal(err)
			}
			if st, err := c.MigrationStatus(ctx); err != nil || !st.Current() || len(st.Applied) == 0 {
				t.Fatalf("status on the application's ledger: %+v %v", st, err)
			}
			cs := c.Contributions()
			cs[0].Generation, cs[0].Tables = sqlstore.Generation+1, append(cs[0].Tables, futureTable(e, prefix+"future_queue"))
			if _, err := migrate.Auto(ctx, db, cfg, cs...); err != nil {
				t.Fatalf("the newer release's migrate: %v", err)
			}
			t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS " + e.dialect.QuoteIdent(prefix+"future_queue")) })
			if err := c.Start(ctx); !errors.Is(err, sqlstore.ErrSchemaTooNew) {
				c.Stop()
				t.Fatalf("Start with the option on a newer ledger: %v, want ErrSchemaTooNew", err)
			}
			blind, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			if st, err := blind.MigrationStatus(ctx); err != nil || st.Newer() {
				t.Fatalf("without the option the status read another ledger: %+v %v", st, err)
			}
			if _, err := sqlstore.New(db, e.dialect, sqlstore.WithMigrationLedger("Bad-Name")); err == nil {
				t.Fatal("a ledger name that is no plain identifier was accepted")
			}
		})
	}
}
