package journal_test

import (
	"context"
	"fmt"
	"log"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// order makes two saved calls. The charge is a Run to show what a reset then does
// to it: do not copy that. A real one is a Do whose action sends workflow.CallKey.
var order = workflow.Define("order", func(ctx workflow.Ctx, item string) (string, error) {
	for _, id := range []string{"reserve", "charge"} {
		if _, err := workflow.Run(ctx, id, func(context.Context) (string, error) {
			fmt.Println(id, item)
			return "ok", nil
		}); err != nil {
			return "", err
		}
	}
	return "sold " + item, nil
})

// table keeps runs in a map. One that saves them to a file or a database does
// so at the end of Update, all or none, and saves nothing when fn fails.
type table map[journal.RunID]*journal.RunState

func (t table) Update(_ context.Context, fn func(journal.Tx) error) error { return fn(t) }

func (t table) Run(id journal.RunID) (*journal.RunState, error) { return t[id], nil }

func (t table) Create(run *journal.RunState) error {
	t[run.Run] = run
	return nil
}

// A store of your own: the table loads and saves, and NewStore brings the
// rules. A second start finds the run done, and makes no call again.
func ExampleNewStore() {
	ctx, store := context.Background(), journal.NewStore(table{}, journal.StoreOptions{})
	for range 2 {
		fmt.Println(workflow.RunInline(ctx, order, "a lamp", workflow.Store(store), workflow.RunIDOf("order-7")))
	}

	run, err := store.View(ctx, "order-7")
	if err != nil {
		log.Fatal(err)
	}
	for _, r := range run.Records {
		fmt.Println(r.Key, r.Status)
	}
	// Output:
	// reserve a lamp
	// charge a lamp
	// sold a lamp <nil>
	// sold a lamp <nil>
	// reserve#0 done
	// charge#0 done
}

// Look before you reset: the charge would be made a second time, with no key by
// which a payment provider could tell that it is the same one.
func ExamplePlanReset() {
	ctx, store := context.Background(), journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, order, "a lamp", workflow.Store(store), workflow.RunIDOf("order-7")); err != nil {
		log.Fatal(err)
	}
	run, err := store.View(ctx, "order-7")
	if err != nil {
		log.Fatal(err)
	}
	plan, err := journal.PlanReset(run, journal.ResetRequest{From: "charge#0"}, func(id journal.RunID) (journal.View, error) {
		return store.View(ctx, id) // for a run with children
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("stays:", plan.Kept)
	for _, c := range plan.Again {
		fmt.Println("again:", c.Key, "no key to match:", c.NoKey)
	}
	// Output:
	// reserve a lamp
	// charge a lamp
	// stays: [reserve#0]
	// again: charge#0 no key to match: true
}
