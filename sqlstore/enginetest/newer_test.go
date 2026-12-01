package enginetest

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow/sqlstore"
)

// recordFuture writes a ledger row a newer release would have written: a
// migration of owner this code has never heard of.
func recordFuture(t *testing.T, e engine, db *sql.DB, prefix, owner, name string) {
	t.Helper()
	d := e.dialect
	cols := d.QuoteIdent("owner") + ", " + d.QuoteIdent("name") + ", " + d.QuoteIdent("checksum") + ", " + d.QuoteIdent("applied_at")
	ins := "INSERT INTO " + d.QuoteIdent(prefix+"migrations") + " (" + cols + ") VALUES (" +
		d.Placeholder(1) + ", " + d.Placeholder(2) + ", " + d.Placeholder(3) + ", " + d.Placeholder(4) + ")"
	if _, err := db.Exec(ins, owner, name, "x", "2027-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
}

// ledgerRows counts the ledger's rows, to prove nothing was applied.
func ledgerRows(t *testing.T, e engine, db *sql.DB, prefix string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + e.dialect.QuoteIdent(prefix+"migrations")).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestNewerSchemaStatusAndStart pins WithNewerSchema: MigrationStatus names
// what a newer release added; without the option Migrate and Start still
// refuse; with it Migrate applies nothing and returns nil and Start starts.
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

			recordFuture(t, e, db, prefix, sqlstore.MigrationOwner, "999_future")
			recordFuture(t, e, db, prefix, sqlstore.UniqueMigrationOwner, "999_future")
			st, err = plain.MigrationStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			want := []string{sqlstore.MigrationOwner + "/999_future", sqlstore.UniqueMigrationOwner + "/999_future"}
			got := st.UnknownNames()
			slices.Sort(got)
			slices.Sort(want)
			if !st.Newer() || !slices.Equal(got, want) || len(st.Pending) != 0 || len(st.Changed) != 0 {
				t.Fatalf("a newer ledger: %+v", st)
			}

			// Without the option: refused, as before.
			if err := plain.Migrate(ctx); !errors.Is(err, sqlstore.ErrSchemaTooNew) {
				t.Fatalf("Migrate without the option: %v, want ErrSchemaTooNew", err)
			}
			if err := plain.Start(ctx); !errors.Is(err, sqlstore.ErrSchemaTooNew) {
				t.Fatalf("Start without the option: %v, want ErrSchemaTooNew", err)
			}

			// With it: nothing applied, Start starts.
			before := ledgerRows(t, e, db, prefix)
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
			if after := ledgerRows(t, e, db, prefix); after != before {
				t.Fatalf("the ledger went from %d to %d rows: something was applied to a newer schema", before, after)
			}
			startWith(t, c)
		})
	}
}

// TestNewerSchemaThatLacksAMigrationIsRefused pins the limit of the option:
// a newer ledger that lacks one of this code's own migrations means the two
// releases disagree on what ran, and is refused with Missing named.
func TestNewerSchemaThatLacksAMigrationIsRefused(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			newClient(t, e, db, prefix)
			recordFuture(t, e, db, prefix, sqlstore.MigrationOwner, "999_future")
			if _, err := db.Exec("DELETE FROM "+e.dialect.QuoteIdent(prefix+"migrations")+" WHERE "+e.dialect.QuoteIdent("name")+" = "+e.dialect.Placeholder(1), "015_run_scopes"); err != nil {
				t.Fatal(err)
			}
			c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix), sqlstore.WithNewerSchema())
			if err != nil {
				t.Fatal(err)
			}
			var tooNew *sqlstore.SchemaTooNewError
			if err := c.Migrate(ctx); !errors.As(err, &tooNew) || !slices.Equal(tooNew.Missing, []string{sqlstore.MigrationOwner + "/015_run_scopes"}) {
				t.Fatalf("Migrate on a diverged ledger: %v, want a SchemaTooNewError with Missing", err)
			}
			if err := c.Start(ctx); !errors.As(err, &tooNew) || len(tooNew.Missing) != 1 {
				t.Fatalf("Start on a diverged ledger: %v", err)
			}
		})
	}
}
