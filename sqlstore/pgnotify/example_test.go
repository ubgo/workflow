package pgnotify_test

import (
	"context"
	"database/sql"
	"log"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the driver "pgx"
	"github.com/ubgo/workflow/sqlstore/pgnotify"
)

// A loop that looks for new orders every minute, and at once when another
// process says that there is one.
func Example() {
	// It needs a Postgres server, so it is compiled and not run.
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	n := pgnotify.New(db)
	ctx := context.Background()

	wake := make(chan struct{}, 1)
	go func() {
		for {
			err := n.Listen(ctx, "new_orders", func() {
				select {
				case wake <- struct{}{}:
				default: // a look is asked for already
				}
			})
			log.Print("listen: ", err)
			time.Sleep(time.Second) // then connect again
		}
	}()

	// Any process, once its new order is committed:
	if err := n.Notify(ctx, "new_orders"); err != nil {
		log.Print(err) // the poll finds the order
	}

	for {
		select {
		case <-wake:
		case <-time.After(time.Minute):
		}
		log.Print("look for new orders")
	}
}
