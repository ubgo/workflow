package outboxtest

import (
	"context"
	"database/sql"
	"fmt"
	"log"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// The app's data is in SQLite, the runs are in another place (here in memory). The start of
// a transaction that is rolled back never reaches the engine.
func Example() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	ship := workflow.Define("ship-order", func(ctx workflow.Ctx, id string) (string, error) {
		return "shipped " + id, nil
	})
	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(ship); err != nil {
		log.Fatal(err)
	}
	go worker.Start(ctx)

	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1) // a database in memory belongs to one connection
	ob, err := outbox.New(db, sqlite.Dialect{})
	if err != nil {
		log.Fatal(err)
	}
	if err := ob.Migrate(ctx); err != nil {
		log.Fatal(err)
	}

	order := func(id string, commit bool) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			log.Fatal(err)
		}
		// ... the app saves the order on tx ...
		if _, err := outbox.Write(ctx, ob, tx, ship, id, outbox.Key("order-"+id), outbox.KeepKey()); err != nil {
			log.Fatal(err)
		}
		end := tx.Rollback
		if commit {
			end = tx.Commit
		}
		if err := end(); err != nil {
			log.Fatal(err)
		}
	}
	order("o1", true)
	order("o2", false)

	relay, err := ob.NewRelay(eng, []outbox.Route{outbox.Target(ship)})
	if err != nil {
		log.Fatal(err)
	}
	n, err := relay.Flush(ctx) // a service calls relay.Start instead
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("started:", n)

	out, err := ship.Attach(eng, ship.Key("order-o1")).Result(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(out)
	// Output:
	// started: 1
	// shipped o1
}
