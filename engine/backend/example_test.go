package backend_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// Runs are found by flow, status and labels. An app builds the query and hands
// it to the engine.
func ExampleRunQuery() {
	ctx := context.Background()
	ship := workflow.Define("ship", func(_ workflow.Ctx, order string) (string, error) { return order, nil })
	eng := engine.New(memory.New())
	for order, buyer := range map[string]string{"order-1": "alice", "order-2": "bob", "order-3": "carol"} {
		if _, err := ship.Start(ctx, eng, order, workflow.Key(order), workflow.Labels(map[string]string{"buyer": buyer})); err != nil {
			log.Fatal(err)
		}
	}

	page, err := eng.Query(ctx, backend.RunQuery{
		Flow:     "ship",
		Statuses: []workflow.RunStatus{workflow.StatusQueued},
		Labels:   map[string]string{"buyer": "bob"},
		Limit:    10,
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, run := range page.Runs {
		fmt.Println(run.Key, run.Status)
	}
	// Output: order-2 queued
}

// What a backend can do beyond keeping and handing out runs is asked before it
// is used. The memory backend has no transactions of an app.
func ExampleHas() {
	be := memory.New()
	fmt.Println("schedules:", backend.Has(be, backend.CapSchedules))
	fmt.Println("transactions:", backend.Has(be, backend.CapTx))

	err := backend.Unsupported(backend.CapTx)
	fmt.Println("refused with ErrUnsupported:", errors.Is(err, workflow.ErrUnsupported))
	// Output:
	// schedules: true
	// transactions: false
	// refused with ErrUnsupported: true
}
