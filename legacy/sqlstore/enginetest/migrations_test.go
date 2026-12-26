package enginetest

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"

	"github.com/ubgo/workflow/sqlstore"
)

// The migration tests build clients with sqlstore.New directly, because
// newClient already migrates.

// recordLegacy writes a row into the numbered releases' ledger,
// <prefix>migrations, as a numbered release this code does not know would
// have: a migration of owner named name.
func recordLegacy(t *testing.T, e engine, db *sql.DB, prefix, owner, name string) {
	t.Helper()
	d := e.dialect
	cols := d.QuoteIdent("owner") + ", " + d.QuoteIdent("name") + ", " + d.QuoteIdent("checksum") + ", " + d.QuoteIdent("applied_at")
	ins := "INSERT INTO " + d.QuoteIdent(prefix+"migrations") + " (" + cols + ") VALUES (" +
		d.Placeholder(1) + ", " + d.Placeholder(2) + ", " + d.Placeholder(3) + ", " + d.Placeholder(4) + ")"
	if _, err := db.Exec(ins, owner, name, "x", "2027-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
}

// TestMigrateRefusesAnUnknownNumberedMigration: a numbered row no release
// of this code wrote is a newer release's; Migrate and Start refuse it with
// a SchemaTooNewError naming it, and nothing is adopted.
func TestMigrateRefusesAnUnknownNumberedMigration(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			db, prefix := e.open(t)
			applyLegacy(t, e, db, prefix, func(string) bool { return true })
			recordLegacy(t, e, db, prefix, sqlstore.MigrationOwner, "999_future")
			c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			err = c.Migrate(context.Background())
			var tooNew *sqlstore.SchemaTooNewError
			if !errors.Is(err, sqlstore.ErrSchemaTooNew) || !errors.As(err, &tooNew) || len(tooNew.Unknown) != 1 || tooNew.Unknown[0] != "999_future" {
				t.Fatalf("Migrate on a newer schema: %v, want a SchemaTooNewError naming 999_future", err)
			}
			if err := c.Start(context.Background()); !errors.Is(err, sqlstore.ErrSchemaTooNew) {
				t.Fatalf("Start on a newer schema: %v, want ErrSchemaTooNew", err)
			}
		})
	}
}

func TestConcurrentMigrateBothSucceed(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			db, prefix := e.open(t)
			var wg sync.WaitGroup
			errs := make([]error, 2)
			for i := range errs {
				c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix))
				if err != nil {
					t.Fatal(err)
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					errs[i] = c.Migrate(context.Background())
				}()
			}
			wg.Wait()
			for i, err := range errs {
				if err != nil {
					t.Errorf("concurrent Migrate %d: %v", i, err)
				}
			}
		})
	}
}

// TestMigrateVersionCheckIsPerOwner pins how the newer-database check is
// scoped by owner: a newer UniqueStore row refuses both the lock store's
// Migrate and the Client's (which applies both owners), named with its
// owner's last path element; a newer queue row does not refuse a
// standalone lock store, which never touches the queue's tables.
func TestMigrateVersionCheckIsPerOwner(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			applyLegacy(t, e, db, prefix, func(string) bool { return true })
			u, err := sqlstore.NewUniqueStore(db, e.dialect, sqlstore.WithTablePrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}

			recordLegacy(t, e, db, prefix, sqlstore.MigrationOwner, "999_future")
			if err := u.Migrate(ctx); err != nil {
				t.Fatalf("lock store Migrate with a newer queue schema: %v, want nil", err)
			}

			recordLegacy(t, e, db, prefix, sqlstore.UniqueMigrationOwner, "999_future")
			var tooNew *sqlstore.SchemaTooNewError
			if err := u.Migrate(ctx); !errors.As(err, &tooNew) || len(tooNew.Unknown) != 1 || tooNew.Unknown[0] != "unique/999_future" {
				t.Fatalf("lock store Migrate with a newer lock schema: %v, want a SchemaTooNewError naming unique/999_future", err)
			}
			c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			err = c.Migrate(ctx)
			if !errors.As(err, &tooNew) || len(tooNew.Unknown) != 2 {
				t.Fatalf("Client Migrate with both owners newer: %v, want a SchemaTooNewError naming both", err)
			}
			got := map[string]bool{tooNew.Unknown[0]: true, tooNew.Unknown[1]: true}
			if !got["999_future"] || !got["unique/999_future"] {
				t.Fatalf("Unknown = %v, want 999_future and unique/999_future", tooNew.Unknown)
			}
		})
	}
}
