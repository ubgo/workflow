package outbox_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"time"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// Order is the input of the flow.
type Order struct {
	ID    int    `json:"id"`
	Buyer string `json:"buyer"`
}

// What the short examples stand on: a flow, the app's database and its engine.
var (
	ctx  = context.Background()
	db   *sql.DB
	eng  workflow.Host
	ship = workflow.Define("order.ship", func(_ workflow.Ctx, o Order) (string, error) {
		return fmt.Sprintf("order %d is on its way to %s", o.ID, o.Buyer), nil
	})
)

// The order and the wish to start its run are saved in one transaction. The
// relay starts the run afterwards, on an engine whose runs are in a database of
// their own.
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

	runsDB, err := sql.Open("pgx", os.Getenv("RUNS_DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer runsDB.Close()
	runs, err := sqlstore.Open(runsDB, pg.Dialect{}) // its Migrate is part of a deploy
	if err != nil {
		log.Fatal(err)
	}
	eng := engine.New(runs.Backend()) // a worker that serves the flow runs here or in another process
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
	if _, err := outbox.Write(ctx, ob, tx, ship, Order{ID: 42, Buyer: "alice"}); err != nil {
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
		Flow:    ship.Name(),
		Columns: []string{"id", "buyer"}, // the input of the run: {"id": 42, "buyer": "alice"}
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(trigger.Create), "statements install it, and", len(trigger.Drop), "remove it. The first:")
	fmt.Println(trigger.Drop[0])
	// Output:
	// 5 statements install it, and 3 remove it. The first:
	// DROP TRIGGER IF EXISTS "flow_orders_c4364257_outbox_ins"
}

// A relay that gives up after ten failures and tells the app what it did not start.
func ExampleOutbox_NewRelay() {
	ob, err := outbox.New(db, pg.Dialect{}, outbox.WithLogger(slog.Default()))
	if err != nil {
		log.Fatal(err)
	}
	relay, err := ob.NewRelay(eng, []outbox.Route{outbox.Target(ship)},
		outbox.WithBackoff(time.Second, time.Minute),
		outbox.WithMaxAttempts(10),
		outbox.WithOnDead(func(ctx context.Context, e outbox.DeadEntry, cause error) {
			slog.Error("not started", "flow", e.Flow, "entry", e.ID, "error", cause)
		}),
		outbox.WithOnDropped(func(ctx context.Context, e outbox.DeadEntry, cause error) {
			slog.Info("not needed", "flow", e.Flow, "key", e.Key, "why", cause)
		}))
	if err != nil {
		log.Fatal(err)
	}
	if err := relay.Start(ctx); err != nil {
		log.Fatal(err)
	}
}

// Every dead entry of a flow is sent again once, after what made it fail is mended. The
// list is read to its end first: an entry that fails again meanwhile is dead again, and
// a loop until none is left would never end.
func ExampleOutbox_Requeue() {
	ob, err := outbox.New(db, pg.Dialect{})
	if err != nil {
		log.Fatal(err)
	}
	var dead []outbox.DeadEntry
	q := outbox.DeadQuery{Flow: ship.Name()}
	for {
		page, err := ob.ListDead(ctx, q)
		if err != nil {
			log.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		dead = append(dead, page...)
		q.After = page[len(page)-1].ID
	}
	for _, e := range dead {
		fmt.Println(e.ID, e.LastErr)
		err := ob.Requeue(ctx, e.ID)
		if errors.Is(err, workflow.ErrNotFound) {
			continue // somebody else has sent it again
		}
		if err != nil {
			log.Fatal(err)
		}
	}
}
