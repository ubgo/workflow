// Command v02sql is the shop on v0.2 with its runs on a SQLite file, as it is
// before and during the change-over of the page. The tests run it on the v0.2
// library, once with "shop" and once with "drain".
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/ubgo/sqlb"
	driversqlite "github.com/ubgo/sqlb/contrib/driver-sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore"
)

var refund = workflow.Workflow{
	Name: "refund",
	Steps: []workflow.Step{
		{Name: "decided", Wait: &workflow.WaitSpec{Event: "decided"}},
		{Name: "pay", After: []string{"decided"}, Run: func(context.Context, []byte) ([]byte, error) { return []byte(`"paid"`), nil }},
	},
}

func run(ctx context.Context, what, path string) error {
	db, err := driversqlite.Open(path)
	if err != nil {
		return err
	}
	defer db.Close()
	opts := []sqlstore.Option{sqlstore.WithPollInterval(20 * time.Millisecond)}
	if what == "drain" {
		// snippet:drain
		opts = append(opts, sqlstore.WithoutScheduler()) // the last old worker: it finishes runs and fires no schedule
		// snippet:end
	}
	c, err := sqlstore.New(db, sqlb.SQLiteDialect{}, opts...)
	if err != nil {
		return err
	}
	if err := c.Migrate(ctx); err != nil {
		return err
	}
	ended := make(chan workflow.RunEvent, 8)
	if err := c.OnRunFinished(func(_ context.Context, ev workflow.RunEvent) { ended <- ev }); err != nil {
		return err
	}
	if err := c.Register(refund); err != nil {
		return err
	}
	if err := c.Start(ctx); err != nil {
		return err
	}
	defer c.Stop()
	if what == "shop" {
		ref, err := c.Enqueue(ctx, workflow.Job{Workflow: "refund", IdempotencyKey: "refund-7", Payload: []byte(`{}`)})
		if err != nil {
			return err
		}
		for {
			if st, err := c.Status(ctx, ref); err != nil || st == workflow.StatusWaiting {
				return err
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if err := c.Signal(ctx, workflow.Event{Name: "decided", Payload: []byte(`{}`)}); err != nil {
		return err
	}
	fmt.Println("refund-7:", (<-ended).Status)
	return nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := run(ctx, os.Args[1], os.Args[2]); err != nil {
		log.Fatal(err)
	}
}
