package recorder_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/recorder"
)

// Charge takes the money for an order.
type Charge struct{}

func (Charge) Name() string { return "bank.charge" }
func (Charge) Keyed() bool  { return true }

func (Charge) Run(ctx context.Context, order string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("bank.charge: called outside a flow, so there is no key")
	}
	return pay(key, order)
}

// pay stands for the bank's API, which takes the money once for each key.
func pay(_, order string) (string, error) { return "paid " + order, nil }

// An engine whose runs are copied to a history, and a look into it.
func Example() {
	pay := workflow.Define("pay", func(ctx workflow.Ctx, order string) (string, error) {
		return workflow.Do(ctx, "charge", Charge{}, order)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	history := recorder.NewMemoryStore() // an app takes recorder/sqlrecorder
	rec, err := recorder.New(history, recorder.WithOutputs(1<<10))
	if err != nil {
		log.Fatal(err)
	}
	eng := engine.New(memory.New(), engine.Observe(rec.Observer()))
	go func() { _ = rec.Run(ctx) }()

	worker := eng.Worker()
	if err := worker.Register(pay); err != nil {
		log.Fatal(err)
	}
	go func() { _ = worker.Start(ctx) }()
	run, err := pay.Start(ctx, eng, "order-1", workflow.Key("order-1"))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := run.Result(ctx); err != nil {
		log.Fatal(err)
	}
	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}

	src, err := recorder.FromEngine(eng)
	if err != nil {
		log.Fatal(err)
	}
	fill, err := rec.Reconciler(src)
	if err != nil {
		log.Fatal(err)
	}
	if err := rec.Flush(ctx); err != nil {
		log.Fatal(err)
	}
	if _, err := fill.Once(ctx); err != nil { // an app calls fill.Run, which does it again and again
		log.Fatal(err)
	}

	page, err := history.Runs(ctx, recorder.Query{Flow: "pay"})
	if err != nil {
		log.Fatal(err)
	}
	for _, r := range page.Runs {
		full, err := history.Run(ctx, r.ID) // with its calls
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(full.Key, full.Status, string(full.Output))
		for _, c := range full.Calls {
			fmt.Println(c.Key, c.Status, string(c.Output))
		}
	}
	// Output:
	// order-1 done "paid order-1"
	// charge#0 done "paid order-1"
}

// The card number never gets into the history.
func ExampleJSONPaths() {
	redact, err := recorder.JSONPaths("card.number", "items.*.note")
	if err != nil {
		log.Fatal(err)
	}
	body := []byte(`{"card":{"holder":"alice","number":"0000"},"items":[{"note":"a gift","sku":"mug"}]}`)
	fmt.Println(string(redact.Redact(recorder.PayloadInfo{Kind: recorder.PayloadInput, Flow: "pay"}, body)))
	// Output:
	// {"card":{"holder":"alice","number":"[REDACTED]"},"items":[{"note":"[REDACTED]","sku":"mug"}]}
}

// What a store of your own does with each write: it takes the row it holds,
// merges the write into it and keeps what comes back. Here a notice that says
// the run is running arrives after a copy that was read later.
func ExampleMergeRun() {
	nine := time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	copied := recorder.RunWrite{Kind: recorder.FromCopy, Run: recorder.Run{
		ID: "r1", Flow: "pay", Status: workflow.StatusDone, Attempt: 1, At: nine.Add(time.Minute), Copied: nine.Add(time.Minute),
	}}
	late := recorder.RunWrite{Kind: recorder.FromNotice, Run: recorder.Run{ID: "r1", Status: workflow.StatusRunning, At: nine}}

	row := recorder.MergeRun(nil, copied) // the store holds no row yet
	fmt.Println(row.Status, row.Attempt)
	row = recorder.MergeRun(&row, late)
	fmt.Println(row.Status, row.Attempt)
	// Output:
	// done 1
	// done 1
}
