package limits_test

import (
	"context"
	"fmt"
	"log"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/limits"
	"github.com/ubgo/workflow/memory"
)

// One import at a time for each account. The second one is queued, and WaitOf
// says what for.
func ExampleWaitOf() {
	checked := workflow.NewSignal[bool]("checked")
	imports := workflow.Define("import", func(ctx workflow.Ctx, account string) (bool, error) {
		return workflow.Wait(ctx, "check", checked)
	}, workflow.Accepts(checked)).LimitBy(1, func(account string) string { return "import:" + account })

	ctx := context.Background()
	be := memory.New()
	eng := engine.New(be)
	worker := eng.Worker()
	if err := worker.Register(imports); err != nil {
		log.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()

	start := func() workflow.RunRef {
		run, err := imports.Start(ctx, eng, "alice")
		if err != nil {
			log.Fatal(err)
		}
		if err := worker.Idle(ctx); err != nil { // the worker has done what it can
			log.Fatal(err)
		}
		return run.Ref()
	}
	first, second := start(), start()

	wait, err := limits.WaitOf(ctx, be, second)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("waits for a slot of", wait.Key)
	for _, holder := range wait.Holders {
		fmt.Println("held by the first run:", holder.Ref.ID == first.ID, "which is", holder.Status)
	}
	fmt.Println("for ever:", wait.Forever())

	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	<-ended
	// Output:
	// waits for a slot of import:alice
	// held by the first run: true which is waiting
	// for ever: false
}
