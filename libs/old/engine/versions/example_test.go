package versions_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/memory"
)

// Version 2 of a flow is bad. New runs go back to version 1, which the worker
// still has, without a deploy.
func ExampleSetCurrent() {
	greet := func(text string) func(workflow.Ctx, string) (string, error) {
		return func(_ workflow.Ctx, name string) (string, error) { return text + name, nil }
	}
	ctx := context.Background()
	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(
		workflow.Define("greet", greet("hello, ")),
		workflow.Define("greet", greet("helo, "), workflow.Version(2)),
	); err != nil {
		log.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()
	if err := worker.Idle(ctx); err != nil { // the worker has said what it serves
		log.Fatal(err)
	}

	// The program that starts runs has only a reference, which names no version.
	start := func() {
		run, err := workflow.Ref[string, string]("greet").Start(ctx, eng, "alice")
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(run.Result(ctx))
	}
	start()
	if err := versions.SetCurrent(ctx, eng, "greet", 1, "bob", versions.Reason("a typing error in version 2")); err != nil {
		log.Fatal(err)
	}
	start()

	err := versions.SetCurrent(ctx, eng, "greet", 3, "bob")
	fmt.Println("a version nobody serves is refused:", errors.Is(err, workflow.ErrMisuse))

	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	<-ended
	// Output:
	// helo, alice <nil>
	// hello, alice <nil>
	// a version nobody serves is refused: true
}

// Version 2 is new, and only a tenth of the new runs try it. Set the current
// version before the workers with the new code start: by default they make the
// highest version they all have the current one.
func ExampleRamp() {
	greet := func(text string) func(workflow.Ctx, string) (string, error) {
		return func(_ workflow.Ctx, name string) (string, error) { return text + name, nil }
	}
	ctx := context.Background()
	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(
		workflow.Define("greet", greet("hello, ")),
		workflow.Define("greet", greet("good day, "), workflow.Version(2)),
	); err != nil {
		log.Fatal(err)
	}
	if err := versions.SetCurrent(ctx, eng, "greet", 1, "bob"); err != nil {
		log.Fatal(err)
	}

	// The worker may start now.
	if err := versions.Ramp(ctx, eng, "greet", 2, 10, "bob", versions.Reason("a new text")); err != nil {
		log.Fatal(err)
	}

	setting, err := versions.Read(ctx, eng.Backend(), "greet")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("current version:", setting.Current)
	fmt.Printf("version %d gets %d%% of the new runs\n", setting.Ramp, setting.RampPct)
	// Output:
	// current version: 1
	// version 2 gets 10% of the new runs
}
