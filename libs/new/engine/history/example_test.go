package history_test

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/memory"
)

// The saved calls of a run say what it did and where it stands.
func ExampleRead() {
	paid := workflow.NewSignal[int]("paid")
	invoice := workflow.Define("invoice", func(ctx workflow.Ctx, buyer string) (int, error) {
		// It only reads. A mail with the invoice would be a Do that sends workflow.CallKey.
		if _, err := workflow.Run(ctx, "price", func(context.Context) (int, error) { return 1999, nil }, workflow.ReadOnly()); err != nil {
			return 0, err
		}
		return workflow.Wait(ctx, "payment", paid)
	}, workflow.Accepts(paid))

	ctx := context.Background()
	be := memory.New()
	eng := engine.New(be)
	worker := eng.Worker()
	if err := worker.Register(invoice); err != nil {
		log.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()
	run, err := invoice.Start(ctx, eng, "alice")
	if err != nil {
		log.Fatal(err)
	}
	if err := worker.Idle(ctx); err != nil { // the run waits for the payment now
		log.Fatal(err)
	}

	view, err := history.Read(ctx, be, run.Ref())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(view.Flow, "is", view.Status)
	for _, call := range view.Records {
		fmt.Println(call.Key, call.Status)
	}

	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	<-ended
	// Output:
	// invoice is waiting
	// price#0 done
	// payment#0 waiting
}

// Before a deploy, a program writes the histories of its runs to a folder.
// workflowtest.ReplayDir then runs the new code over them and finds the runs
// it would break.
func ExampleWriteLive() {
	greet := workflow.Define("greet", func(_ workflow.Ctx, name string) (string, error) { return "hello, " + name, nil })
	flows := []workflow.Definition{greet} // the slice the worker registers

	ctx := context.Background()
	be := memory.New()
	eng := engine.New(be)
	for _, name := range []string{"alice", "bob"} {
		if _, err := greet.Start(ctx, eng, name); err != nil {
			log.Fatal(err)
		}
	}

	dir, err := os.MkdirTemp("", "histories")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)
	n, err := history.WriteLive(ctx, be, dir, flows, history.PerVersion(10))
	fmt.Println(n, "histories written", err)
	// Output: 2 histories written <nil>
}
