package memory_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// An engine and its worker, with nothing to install.
func ExampleNew() {
	greet := workflow.Define("greet", func(ctx workflow.Ctx, name string) (string, error) {
		return "hello " + name, nil
	})

	ctx := context.Background()
	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(greet); err != nil {
		log.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- worker.Start(ctx) }()

	run, err := greet.Start(ctx, eng, "alice")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(run.Result(ctx))

	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("stopped:", <-stopped)
	// Output:
	// hello alice <nil>
	// stopped: <nil>
}

// A flow that sleeps for a day, tested without waiting for it.
func ExampleWithClock() {
	remind := workflow.Define("remind", func(ctx workflow.Ctx, name string) (string, error) {
		if err := workflow.Sleep(ctx, "a-day", 24*time.Hour); err != nil {
			return "", err
		}
		return "reminded " + name, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
	eng := engine.New(memory.New(memory.WithClock(c)), engine.Clock(c))
	worker := eng.Worker()
	if err := worker.Register(remind); err != nil {
		log.Fatal(err)
	}
	go func() { _ = worker.Start(ctx) }()

	run, err := remind.Start(ctx, eng, "bob")
	if err != nil {
		log.Fatal(err)
	}
	if err := eng.Idle(ctx); err != nil { // until the run sleeps
		log.Fatal(err)
	}
	info, err := run.Info(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(info.Status)

	c.Advance(24 * time.Hour)
	fmt.Println(run.Result(ctx))
	// Output:
	// waiting
	// reminded bob <nil>
}
