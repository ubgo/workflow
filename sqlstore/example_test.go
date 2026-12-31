package sqlstore_test

import (
	"context"
	"database/sql"
	"log"
	"os"
	"os/signal"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
)

// A worker whose runs are kept in Postgres. For SQLite the driver, the data
// source name and the dialect are other ones, and nothing else.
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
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
	log.Print(worker.Start(ctx)) // until the program is interrupted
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
