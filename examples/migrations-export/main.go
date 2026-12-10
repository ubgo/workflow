// Command migrations-export shows how sqlstore's schema reaches a
// database. sqlstore declares its tables once and hands them to
// contrib/migrate's auto mode: Migrate brings the database to them under a
// ledger and the engine's lock, an application that migrates its own
// modules the same way passes sqlstore's contributions in its one
// migrate.Auto call, and InstallScript hands the DDL to a tool of your own
// (goose, Atlas, Flyway, a DBA review). It also shows a lock store migrated
// on its own, the refusal of a schema a newer release wrote, and the
// Postgres-only WithSchema option.
//
// It is the program behind docs/operations/migrations.md: the guide copies
// its regions (marked "snippet:") and task docs:snippets fails when they
// drift.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ubgo/sqlb"
	driversqlite "github.com/ubgo/sqlb/contrib/driver-sqlite"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/ddl"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// main runs the example and exits non-zero on error.
func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "migrations-export:", err)
		os.Exit(1)
	}
}

// run is main without the process exit, so the test drives the same code.
func run(ctx context.Context) (err error) {
	dir, err := os.MkdirTemp("", "migrations-export-*")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()

	// steps are the program's parts in the order the guide shows them; each
	// works on its own database file in dir.
	steps := []func() error{
		func() error { return migrateAndList(ctx, filepath.Join(dir, "app.db")) },
		func() error { return oneAutoCall(ctx, filepath.Join(dir, "whole.db")) },
		func() error { return export(filepath.Join(dir, "sql")) },
		func() error { return applyYourself(ctx, filepath.Join(dir, "tool.db")) },
		func() error { return uniqueOnly(ctx, filepath.Join(dir, "locks.db")) },
		func() error { return owners(filepath.Join(dir, "owners.db")) },
		func() error { return tooNew(ctx, filepath.Join(dir, "app.db")) },
		schemaOption,
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

// migrateAndList runs Migrate twice and prints what the ledger recorded.
func migrateAndList(ctx context.Context, path string) (err error) {
	db, err := driversqlite.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	// snippet:migrate
	c, err := sqlstore.New(db, sqlb.SQLiteDialect{})
	if err != nil {
		return err
	}
	// Run it at deploy time, before Start, from as many processes as you
	// like: each change is applied once, with its ledger row, under the
	// engine's lock.
	if err := c.Migrate(ctx); err != nil {
		return err
	}
	if err := c.Migrate(ctx); err != nil { // a second call finds nothing to do
		return err
	}
	// snippet:end

	fmt.Println("ledger after Migrate:")
	return printLedger(ctx, db, "wf_")
}

// oneAutoCall migrates sqlstore beside an application's own module in one
// migrate.Auto call, the way an application that declares its own tables
// does.
func oneAutoCall(ctx context.Context, path string) (err error) {
	db, err := driversqlite.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	c, err := sqlstore.New(db, sqlb.SQLiteDialect{})
	if err != nil {
		return err
	}

	// snippet:auto
	// The application's own tables, declared once like sqlstore's.
	orders := sqlb.Table{Name: "orders"}
	orderID := sqlb.Col[string](orders, "id")
	app := migrate.Contribution{Owner: "acme/orders", Generation: 1, Tables: []migrate.Table{
		sqlite.CreateTable(orders).Column(ddl.Column(orderID)).Clause(sqlite.PrimaryKey(orderID)),
	}}

	// sqlstore's config names its ledger, its lock and the rows its
	// numbered releases left (Config.Legacy); the app adds its own module.
	cfg := c.MigrateConfig()
	res, err := migrate.Auto(ctx, db, cfg, append(c.Contributions(), app)...)
	if err != nil {
		return err
	}
	// snippet:end
	fmt.Printf("one Auto call: %d changes, %d owners\n", len(res.Applied), len(c.Contributions())+1)
	return nil
}

// export writes the DDL of an empty database as one .sql file, the way a
// team that ships DDL through its own tool would.
func export(dir string) error {
	// snippet:export
	script, err := sqlstore.InstallScript(sqlb.PostgresDialect{},
		sqlstore.WithTablePrefix("jobs_"), // the same table options the app's New gets
	)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil { // rwxr-xr-x: anyone may read the script
		return err
	}
	var body strings.Builder
	for _, st := range script {
		body.WriteString(st.SQL + ";\n\n")
	}
	if err := os.WriteFile(filepath.Join(dir, "sqlstore_install.sql"), []byte(body.String()), 0o644); err != nil { // rw-r--r--
		return err
	}
	// snippet:end
	fmt.Printf("wrote sqlstore_install.sql: %d statements\n", len(script))
	return nil
}

// applyYourself applies InstallScript with plain Exec calls, as an external
// tool would, then starts a client that never ran Migrate.
func applyYourself(ctx context.Context, path string) (err error) {
	db, err := driversqlite.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	// snippet:apply
	script, err := sqlstore.InstallScript(sqlb.SQLiteDialect{})
	if err != nil {
		return err
	}
	for _, st := range script {
		if _, err := db.ExecContext(ctx, st.SQL); err != nil {
			return err
		}
	}
	// Start checks that the tables are readable, not the ledger, so a client
	// starts on a schema applied this way without calling Migrate.
	c, err := sqlstore.New(db, sqlb.SQLiteDialect{})
	if err != nil {
		return err
	}
	if err := c.Register(workflow.Workflow{Name: "noop", Steps: []workflow.Step{{Name: "only", Run: func(_ context.Context, in []byte) ([]byte, error) { return in, nil }}}}); err != nil {
		return err
	}
	if err := c.Start(ctx); err != nil {
		return err
	}
	c.Stop()
	// snippet:end
	fmt.Println("started on a schema applied without Migrate")
	return nil
}

// uniqueOnly migrates only the uniqueness-lock store into an empty database,
// as an app on Hatchet that wants durable unique jobs would.
func uniqueOnly(ctx context.Context, path string) (err error) {
	db, err := driversqlite.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	// snippet:unique
	locks, err := sqlstore.NewUniqueStore(db, sqlb.SQLiteDialect{})
	if err != nil {
		return err
	}
	if err := locks.Migrate(ctx); err != nil { // its own owner: only the lock tables
		return err
	}
	// snippet:end
	fmt.Println("ledger after UniqueStore.Migrate:")
	return printLedger(ctx, db, "wf_")
}

// owners lists the owners Client.Migrate applies, and the outbox's, which
// only Outbox.Migrate does.
func owners(path string) (err error) {
	db, err := driversqlite.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	// snippet:owners
	c, err := sqlstore.New(db, sqlb.SQLiteDialect{})
	if err != nil {
		return err
	}
	box, err := outbox.New(db, sqlb.SQLiteDialect{})
	if err != nil {
		return err
	}
	fmt.Println("owners Client.Migrate applies:")
	for _, ct := range c.Contributions() {
		fmt.Printf("  %s, tables: %d\n", ct.Owner, len(ct.Tables)) // the ledger keys every row by its owner
	}
	fmt.Printf("Outbox.Migrate applies %s\n", box.Contribution().Owner)
	// snippet:end
	return nil
}

// tooNew records what a newer release's Migrate would (the queue's state at
// a later generation) and shows that Migrate and Start refuse the database.
func tooNew(ctx context.Context, path string) (err error) {
	db, err := driversqlite.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	// Stands in for a newer release's Migrate.
	if _, err := db.ExecContext(ctx, `INSERT INTO wf_sqlb_migrations (owner, name, checksum, applied_at, seq, kind, generation)
		VALUES (?, 'state/999', 'x', '2027-01-01T00:00:00Z', 999, 'state', ?)`, sqlstore.MigrationOwner, sqlstore.Generation+1); err != nil {
		return err
	}

	c, err := sqlstore.New(db, sqlb.SQLiteDialect{})
	if err != nil {
		return err
	}
	// snippet:too-new
	err = c.Migrate(ctx)
	if tooNew, ok := errors.AsType[*sqlstore.SchemaTooNewError](err); ok {
		// The code is older than the schema: deploy the newer release again
		// rather than run this one. Nothing was changed.
		fmt.Println("refused, the database has:", tooNew.Unknown)
	}
	// snippet:end
	if !errors.Is(err, sqlstore.ErrSchemaTooNew) {
		return fmt.Errorf("calling Migrate on a newer schema: %v, want ErrSchemaTooNew", err)
	}
	if err := c.Start(ctx); !errors.Is(err, sqlstore.ErrSchemaTooNew) {
		return fmt.Errorf("calling Start on a newer schema: %v, want ErrSchemaTooNew", err)
	}
	fmt.Println("Start refused too:", sqlstore.ErrSchemaTooNew)
	return nil
}

// schemaOption shows WithSchema: schema-qualified DDL for Postgres, and the
// refusal on SQLite.
func schemaOption() error {
	// snippet:schema
	script, err := sqlstore.InstallScript(sqlb.PostgresDialect{},
		sqlstore.WithTablePrefix("wf_"),
		sqlstore.WithSchema("jobs"), // the schema must exist; Migrate does not create it
	)
	if err != nil {
		return err
	}
	fmt.Println("postgres:", firstLine(script[0].SQL))

	_, err = sqlstore.InstallScript(sqlb.SQLiteDialect{}, sqlstore.WithSchema("jobs"))
	fmt.Println("sqlite:", err)
	// snippet:end
	if err == nil {
		return errors.New("WithSchema on SQLite was accepted")
	}
	return nil
}

// firstLine returns the first line of a statement without a trailing "(",
// so the program prints one short line per statement.
func firstLine(s string) string {
	s, _, _ = strings.Cut(strings.TrimSpace(s), "\n")
	return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), "("))
}

// printLedger lists, per owner, what the auto-mode ledger recorded: how
// many changes it applied and the state it reached.
func printLedger(ctx context.Context, db *sql.DB, prefix string) (err error) {
	rows, err := db.QueryContext(ctx, `SELECT owner, kind, COUNT(*) FROM `+prefix+`sqlb_migrations GROUP BY owner, kind ORDER BY owner, kind`)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var owner, kind string
		var n int
		if err := rows.Scan(&owner, &kind, &n); err != nil {
			return err
		}
		fmt.Printf("  %s %s x%d\n", owner, kind, n)
	}
	return rows.Err()
}
