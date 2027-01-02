package sqlstore_test

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
)

// A worker whose runs are kept in Postgres, and that finishes the runs under way
// before the program ends. For SQLite the driver, the data source name and the
// dialect are other ones, and nothing else.
func Example() {
	// This module has no database driver, so it is compiled and not run. The
	// app imports one: _ "github.com/jackc/pgx/v5/stdlib"
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(20)

	store, err := sqlstore.Open(db, pg.Dialect{})
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := store.Migrate(ctx); err != nil { // or once per deploy, before the workers start
		log.Fatal(err)
	}

	greet := workflow.Define("greet", func(_ workflow.Ctx, name string) (string, error) {
		return "hello, " + name, nil
	})
	eng := engine.New(store.Backend())
	worker := eng.Worker()
	if err := worker.Register(greet); err != nil {
		log.Fatal(err)
	}
	if _, err := greet.Start(ctx, eng, "alice"); err != nil {
		log.Fatal(err)
	}

	// Start does not get ctx: its end would cut the calls that are running.
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.Background()) }()
	select {
	case err := <-ended: // it could not start
		log.Fatal(err)
	case <-ctx.Done(): // the program is told to stop
	}
	limit, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := errors.Join(worker.Drain(limit), <-ended); err != nil {
		log.Print(err) // a call was still running after 20 seconds: another worker goes on with its run
	}
}

// A run is started in the transaction that saves the order, so there is never
// an order without its run, nor a run without its order.
func ExampleBackend_StartTx() {
	// This module has no database driver, so it is compiled and not run.
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	store, err := sqlstore.Open(db, pg.Dialect{})
	if err != nil {
		log.Fatal(err)
	}
	eng := engine.New(store.Backend())
	ship := workflow.Ref[int, string]("order.ship") // another program has the flow

	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }() // does nothing after the commit
	if _, err := tx.ExecContext(ctx, "INSERT INTO orders (id, buyer) VALUES ($1, $2)", 42, "alice"); err != nil {
		log.Fatal(err)
	}
	// Engine.Tx makes the typed start use Backend.StartTx.
	if _, err := ship.Start(ctx, eng.Tx(tx), 42); err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		log.Fatal(err)
	}
	eng.Wake() // the workers of this process look for the run now
}

// A SQLite file is opened with a busy timeout and in WAL mode.
func ExampleOpen_sqlite() {
	db, err := sql.Open("sqlite", "shop.db?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)") // import _ "modernc.org/sqlite"
	if err != nil {
		log.Fatal(err)
	}
	store, err := sqlstore.Open(db, sqlite.Dialect{})
	if err != nil {
		log.Fatal(err)
	}
	_ = store.Backend() // for engine.New
}

// Migrate is a step of the deploy, before the new workers start.
func ExampleStore_Migrate() {
	var store *sqlstore.Store // from Open
	err := store.Migrate(context.Background())
	if errors.Is(err, sqlstore.ErrSchemaTooNew) {
		log.Fatal("a newer release has migrated this database: deploy that one")
	}
	if err != nil {
		log.Fatal(err)
	}
}

// An app that migrates its own tables with migrate.Auto adds the store's to the
// same call, and does not call Migrate.
func ExampleStore_Contribution() {
	var (
		ctx   = context.Background()
		store *sqlstore.Store      // from Open
		own   migrate.Contribution // the app's own tables
	)
	if _, err := migrate.Auto(ctx, store.DB(), store.MigrateConfig(), own, store.Contribution()); err != nil {
		log.Fatal(err)
	}
}
