package enginetest

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"slices"
	"testing"

	"github.com/ubgo/sqlb"
	driverpgx "github.com/ubgo/sqlb/contrib/driver-pgx"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestWithSchema_ARoleThatCreatesOnlyInItsSchema migrates under WithSchema
// as a role that may create objects in the store's schema and nowhere
// else, as a platform that gives each service a schema of its own does:
// the auto-mode ledger lands beside the tables, so the role needs no
// CREATE on the search path.
//
//   - A database the numbered releases (up to v0.2.7) migrated under
//     WithSchema as this role, its tables in the schema and owned by the
//     role, and its old ledger <prefix>migrations on the search path,
//     owned "<owner>@<schema>": the switch reads the old ledger there (the
//     role may only SELECT it), adopts every row into
//     <schema>.<prefix>sqlb_migrations, renames the tables to the naming
//     convention (which takes their owner), creates nothing on the search
//     path, and a second Migrate writes nothing.
//   - A fresh schema: Migrate creates every table and the ledger in it, the
//     outbox's too, and a run goes through.
func TestWithSchema_ARoleThatCreatesOnlyInItsSchema(t *testing.T) {
	dsn := os.Getenv(envPostgresDSN)
	if dsn == "" {
		t.Skipf("%s unset: Postgres cases skipped (run task test:pg)", envPostgresDSN)
	}
	ctx := context.Background()
	e := engine{name: "postgres", dialect: sqlb.PostgresDialect{}}
	admin, err := driverpgx.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	exec := func(db *sql.DB, q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	id := randHex(4)
	role, old, fresh, prefix := "wfrole_"+id, "wfold_"+id, "wffresh_"+id, "wf_"
	exec(admin, "CREATE SCHEMA "+old)
	exec(admin, "CREATE SCHEMA "+fresh)
	t.Cleanup(func() {
		for _, q := range []string{"DROP SCHEMA IF EXISTS " + old + " CASCADE", "DROP SCHEMA IF EXISTS " + fresh + " CASCADE",
			`DROP TABLE IF EXISTS "` + prefix + `migrations"`, "DROP OWNED BY " + role, "DROP ROLE IF EXISTS " + role} {
			_, _ = admin.ExecContext(ctx, q)
		}
	})

	// What a numbered release left under WithSchema(old), built by the
	// administrator: the tables in old, the old ledger on the search path.
	c, err := sqlstore.New(admin, e.dialect, sqlstore.WithTablePrefix(prefix), sqlstore.WithSchema(old))
	if err != nil {
		t.Fatal(err)
	}
	ls := c.LegacyLedgers()
	l, err := migrate.NewLedger(e.dialect, prefix+"migrations", migrate.EngineLock(e.dialect, old+"."+prefix+"migrate"))
	if err != nil {
		t.Fatal(err)
	}
	var ms []migrate.Migration
	for _, ll := range ls {
		for _, m := range ll.Known {
			m.Owner = oldOwner(ll.Owner) + "@" + old // how the numbered releases recorded it
			ms = append(ms, m)
		}
	}
	if _, err := l.ApplyDB(ctx, admin, ms...); err != nil {
		t.Fatalf("the numbered migrations: %v", err)
	}
	before := rowsOf(t, e, admin, prefix+"migrations")

	// The role: CREATE on its schemas only, read on the old ledger, rows of
	// the tables a numbered release made.
	exec(admin, "CREATE ROLE "+role+" LOGIN PASSWORD 'pw_"+id+"'")
	exec(admin, "REVOKE CREATE ON SCHEMA public FROM PUBLIC")
	for _, s := range []string{old, fresh} {
		exec(admin, "GRANT USAGE, CREATE ON SCHEMA "+s+" TO "+role)
	}
	exec(admin, "GRANT USAGE ON SCHEMA public TO "+role)
	exec(admin, `GRANT SELECT ON "`+prefix+`migrations" TO `+role)
	exec(admin, "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA "+old+" TO "+role)
	exec(admin, "GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA "+old+" TO "+role)
	// The tables are the role's, as when the numbered release ran as it:
	// renaming a table to the naming convention takes its owner on
	// Postgres, and the sequences follow their tables.
	exec(admin, "DO $$ DECLARE r record; BEGIN FOR r IN SELECT tablename FROM pg_tables WHERE schemaname = '"+old+"' LOOP EXECUTE format('ALTER TABLE %I.%I OWNER TO "+role+"', '"+old+"', r.tablename); END LOOP; END $$")
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(role, "pw_"+id)
	db, err := driverpgx.Open(u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var canCreate bool
	if err := db.QueryRowContext(ctx, "SELECT has_schema_privilege(current_user, current_schema(), 'CREATE')").Scan(&canCreate); err != nil || canCreate {
		t.Fatalf("the role may create on the search path (%v, %v): the test proves nothing", canCreate, err)
	}

	searchPath := func() []string {
		t.Helper()
		rows, err := admin.QueryContext(ctx, "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_name LIKE $1 ORDER BY 1", prefix+"%")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		var out []string
		for rows.Next() {
			var n string
			if err := rows.Scan(&n); err != nil {
				t.Fatal(err)
			}
			out = append(out, n)
		}
		return out
	}
	ledgerRows := func(schema string) int {
		t.Helper()
		var n int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "`+schema+`"."`+prefix+`sqlb_migrations"`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	baselines := func(schema string) int {
		t.Helper()
		var n int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "`+schema+`"."`+prefix+`sqlb_migrations" WHERE "kind" = 'baseline'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// The switch, as the role.
	sw, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix), sqlstore.WithSchema(old))
	if err != nil {
		t.Fatal(err)
	}
	if err := sw.Migrate(ctx); err != nil {
		t.Fatalf("the switch as a role that creates only in %s: %v", old, err)
	}
	if got := baselines(old); got != len(before) {
		t.Fatalf("adopted %d rows into %s.%ssqlb_migrations, want the %d numbered rows", got, old, prefix, len(before))
	}
	n := ledgerRows(old)
	if err := sw.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if got := ledgerRows(old); got != n {
		t.Fatalf("a second Migrate wrote %d ledger rows", got-n)
	}
	if got := rowsOf(t, e, admin, prefix+"migrations"); !slices.Equal(got, before) {
		t.Fatal("the switch changed the old ledger")
	}
	if got := searchPath(); !slices.Equal(got, []string{prefix + "migrations"}) {
		t.Fatalf("tables under %s on the search path after the switch: %v, want only the old ledger", prefix, got)
	}

	// A fresh schema, as the role: the queue, the outbox and their ledger.
	fc, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix), sqlstore.WithSchema(fresh), sqlstore.WithPollInterval(testPoll))
	if err != nil {
		t.Fatal(err)
	}
	if err := fc.Migrate(ctx); err != nil {
		t.Fatalf("a fresh schema as the role: %v", err)
	}
	ob, err := outbox.New(db, e.dialect, outbox.WithTablePrefix(prefix), outbox.WithSchema(fresh))
	if err != nil {
		t.Fatal(err)
	}
	if err := ob.Migrate(ctx); err != nil {
		t.Fatalf("the outbox in a fresh schema as the role: %v", err)
	}
	if got := searchPath(); !slices.Equal(got, []string{prefix + "migrations"}) {
		t.Fatalf("tables under %s on the search path after the fresh migrate: %v", prefix, got)
	}
	if got := baselines(fresh); got != 0 {
		t.Fatalf("a fresh schema adopted %d rows", got)
	}
	ctx2 := startWith(t, fc, workflow.Workflow{Name: "w", Steps: []workflow.Step{{Name: "a", Run: func(_ context.Context, in []byte) ([]byte, error) { return in, nil }}}})
	ref, err := fc.Enqueue(ctx2, workflow.Job{Workflow: "w"})
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, fc, ref, workflow.StatusSucceeded)
}
