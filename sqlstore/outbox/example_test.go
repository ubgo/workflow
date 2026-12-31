package outbox_test

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// The order and the wish to start its run are saved in one transaction. The
// relay starts the run afterwards, on an engine that may keep its runs
// anywhere.
func ExampleWrite() {
	// This module has no database driver, so it is compiled and not run. The
	// app imports one: _ "github.com/jackc/pgx/v5/stdlib"
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	ob, err := outbox.New(db, pg.Dialect{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	if err := ob.Migrate(ctx); err != nil {
		log.Fatal(err)
	}

	ship := workflow.Define("order.ship", func(_ workflow.Ctx, order int) (string, error) {
		return fmt.Sprintf("order %d is on its way", order), nil
	})
	eng := engine.New(memory.New())
	relay, err := ob.NewRelay(eng, []outbox.Route{outbox.Target(ship)})
	if err != nil {
		log.Fatal(err)
	}
	if err := relay.Start(ctx); err != nil { // it works in the background
		log.Fatal(err)
	}
	defer relay.Stop()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }() // does nothing after the commit
	if _, err := tx.ExecContext(ctx, "INSERT INTO orders (id, buyer) VALUES ($1, $2)", 42, "alice"); err != nil {
		log.Fatal(err)
	}
	if _, err := outbox.Write(ctx, ob, tx, ship, 42); err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		log.Fatal(err)
	}
	relay.Notify() // look now, not at the next poll
}

// A trigger starts a run for each new row of a table, whichever program wrote
// the row. ChangeTrigger only writes the SQL: run Create in a migration, after
// the one that makes the outbox table.
func ExampleChangeTrigger() {
	trigger, err := outbox.ChangeTrigger(sqlite.Dialect{}, outbox.TriggerSpec{
		Table:   "orders",
		Ops:     []outbox.ChangeOp{outbox.OnInsert},
		Flow:    "order.ship",
		Columns: []string{"id", "buyer"}, // the input of the run: {"id": 42, "buyer": "alice"}
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(trigger.Create), "statements install it, and this one removes it:")
	fmt.Println(trigger.Drop[0])
	// Output:
	// 2 statements install it, and this one removes it:
	// DROP TRIGGER IF EXISTS "flow_orders_outbox_ins"
}
