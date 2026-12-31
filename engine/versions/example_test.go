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
