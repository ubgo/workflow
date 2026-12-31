package engine_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// An engine starts runs and a worker runs them. The runs are kept in memory
// here; with the backend of a sqlstore.Store the same code keeps them in a
// database.
func Example() {
	greet := workflow.Define("greet", func(_ workflow.Ctx, name string) (string, error) {
		return "hello, " + name, nil
	})

	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(greet); err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()

	run, err := greet.Start(ctx, eng, "alice")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(run.Result(ctx)) // waits for the run

	// At the end of the program: take no new run, and finish those under way.
	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("worker stopped:", <-ended)
	// Output:
	// hello, alice <nil>
	// worker stopped: <nil>
}

// A flow runs every day at nine. The engine and its backend share a fake clock,
// so the test moves the time by hand and waits for the worker with Idle.
func ExampleWorker_Schedule() {
	report := workflow.Define("report", func(ctx workflow.Ctx, team string) (string, error) {
		planned := workflow.Info(ctx).Tick // never the clock: a late run is still the run of its day
		fmt.Println("report for", team, "of", planned.Format("2006-01-02 15:04"))
		return "", nil
	})

	clk := clock.NewFake(time.Date(2030, 1, 1, 8, 0, 0, 0, time.UTC))
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk))
	worker := eng.Worker()
	if err := worker.Register(report); err != nil {
		log.Fatal(err)
	}
	if err := worker.Schedule(workflow.Schedule(report, "daily", cron.Spec{Expr: "0 9 * * *"}, "sales")); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()

	idle := func() {
		if err := worker.Idle(ctx); err != nil {
			log.Fatal(err)
		}
	}
	idle() // the schedule is written
	fmt.Println("it is eight")
	clk.Advance(time.Hour)
	idle() // the run of nine o'clock has ended

	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	<-ended
	// Output:
	// it is eight
	// report for sales of 2030-01-01 09:00
}
