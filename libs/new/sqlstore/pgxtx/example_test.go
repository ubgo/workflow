package pgxtx_test

import (
	"context"
	"database/sql"
	"log"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/ubgo/workflow/sqlstore/pgxtx"
)

// One pgx transaction holds the app's own write and one made by code that
// knows only database/sql.
func ExampleRun() {
	// It needs a Postgres server, so it is compiled and not run.
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close(ctx)

	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO orders (id, buyer) VALUES ($1, $2)", 42, "alice"); err != nil {
			return err
		}
		return pgxtx.Run(ctx, tx, func(stx *sql.Tx) error {
			// outbox.Write(ctx, ob, stx, ShipOrder, order) goes here in an app that uses the outbox.
			_, err := stx.ExecContext(ctx, "INSERT INTO audit (line) VALUES ($1)", "order 42 of alice")
			return err
		})
	})
	if err != nil {
		log.Print(err) // neither row is there
	}
}
