package undo_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// Bill is a part of what one supplier gets.
type Bill struct {
	Supplier string
	Cents    int
}

// Pay pays a bill, and can get the money back.
type Pay struct{}

func (Pay) Name() string                                  { return "supplier.pay" }
func (Pay) Keyed() bool                                   { return true }
func (Pay) Run(ctx context.Context, b Bill) (bool, error) { return send(ctx) }
func (Pay) CanUndo() bool                                 { return true }

func (Pay) Undo(ctx context.Context, b Bill, _ bool) error {
	_, err := send(ctx)
	fmt.Println(b.Supplier, "gives back", b.Cents)
	return err
}

// Credit asks for the money of a bill. The supplier of the roof says no to the first one.
type Credit struct{}

func (Credit) Name() string { return "supplier.credit" }
func (Credit) Keyed() bool  { return true }

func (Credit) Run(ctx context.Context, b Bill) (bool, error) {
	if b == (Bill{"roof", 100}) {
		return false, workflow.Permanent(errors.New("only the owner may do that"))
	}
	return send(ctx)
}

// send stands for a request to a supplier, which does the work of a key once.
func send(ctx context.Context) (bool, error) {
	_, ok := workflow.CallKey(ctx)
	if !ok {
		return false, errors.New("called outside a flow, so there is no key")
	}
	return true, nil
}

// An order paid two suppliers, each in a child of one Spawn, and then each child gives all
// back. That of the roof failed in the middle. No reset finishes its work, since a part is
// back already. undo.Run does: it gives back what is left, and passes over the rest.
func ExampleRun_childHalfGivenBack() {
	supply := workflow.Define("supply", func(ctx workflow.Ctx, supplier string) (string, error) {
		bills := []Bill{{supplier, 100}, {supplier, 250}}
		var paid []workflow.CallRef
		for _, b := range bills {
			if _, err := workflow.Do(ctx, "pay", Pay{}, b); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			paid = append(paid, ref)
		}
		// The order is off: the newest goes back first. In an app a Retry with a long Until
		// stands here, so that the child does not fail over an outage.
		for i := len(bills) - 1; i >= 0; i-- {
			if _, err := workflow.Do(workflow.Compensating(ctx, paid[i]), "credit", Credit{}, bills[i]); err != nil {
				return "", err
			}
		}
		return "given back", nil
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		group, err := workflow.Spawn(ctx, "supply", supply, []string{"panels", "roof"})
		if err != nil {
			return "", err
		}
		all, err := workflow.Wait(ctx, "all", group.Done())
		if err != nil {
			return "", err
		}
		if all.Failed > 0 {
			return "", fmt.Errorf("%d supplier did not give all back", all.Failed)
		}
		return "off", nil
	})

	ctx := context.Background()
	store := journal.NewMemoryJournal() // an app uses the store of its engine
	_, err := workflow.RunInline(ctx, order, "solar", workflow.Store(store), workflow.RunIDOf("order-42"))
	fmt.Println("failed:", err != nil)

	read := func(run journal.RunID) (journal.View, error) { return store.View(ctx, run) }
	view, err := read("order-42")
	if err != nil {
		log.Fatal(err)
	}
	_, err = journal.PlanReset(view, journal.ResetRequest{From: "supply#0", KeepDone: true}, read) // an engine has PlanReset too
	var forward *journal.ForwardError
	fmt.Println("no reset:", errors.As(err, &forward))

	pay, _ := undo.Undoable(Pay{})
	res, err := undo.Run(ctx, store, "order-42", []undo.Action{pay})
	fmt.Println(len(res.Undone), "undone,", len(res.GivenBack), "given back before,", err)
	// Output:
	// failed: true
	// no reset: true
	// roof gives back 100
	// 1 undone, 3 given back before, <nil>
}
