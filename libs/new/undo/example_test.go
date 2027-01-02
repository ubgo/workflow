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

// Charge takes money from a card, and can give it back.
type Charge struct{}

func (Charge) Name() string { return "card.charge" }
func (Charge) Keyed() bool  { return true }

// Run returns the receipt of the bank.
func (Charge) Run(ctx context.Context, cents int) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("card.charge: called outside a flow, so there is no key")
	}
	request(key, "the bank takes", cents)
	return "receipt-7", nil
}

func (Charge) CanUndo() bool { return true }

// Undo gets the input of the call and its saved result. It may run twice, and
// sends a key as Run does: an undo has a CallKey of its own.
func (Charge) Undo(ctx context.Context, cents int, receipt string) error {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return errors.New("undo card.charge: called outside a flow, so there is no key")
	}
	request(key, "the bank gives back", cents, "of", receipt)
	return nil
}

// request stands for a request to a provider, which does the work of a key once.
func request(_ string, what ...any) { fmt.Println(what...) }

// Mail sends a letter. Nothing takes a letter back.
type Mail struct{}

func (Mail) Name() string { return "mail.send" }
func (Mail) Keyed() bool  { return true }

func (Mail) Run(ctx context.Context, _ int) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("mail.send: called outside a flow, so there is no key")
	}
	request(key, "the mail is sent")
	return "sent", nil
}

// order takes the money and sends a mail.
var order = workflow.Define("order", func(ctx workflow.Ctx, cents int) (string, error) {
	if _, err := workflow.Do(ctx, "charge", Charge{}, cents); err != nil {
		return "", err
	}
	return workflow.Do(ctx, "mail", Mail{}, cents)
})

// A run that is done is taken back. The second Run finds that nothing is left to
// do, and calls nobody.
func ExampleRun() {
	ctx := context.Background()
	store := journal.NewMemoryJournal() // an app uses the store of its engine
	if _, err := workflow.RunInline(ctx, order, 1999, workflow.Store(store), workflow.RunIDOf("order-42")); err != nil {
		log.Fatal(err)
	}

	charge, _ := undo.Undoable(Charge{})
	for range 2 {
		res, err := undo.Run(ctx, store, "order-42", []undo.Action{charge}, undo.Skip("mail#0"))
		fmt.Println(res.Undone, err)
	}
	// Output:
	// the bank takes 1999
	// the mail is sent
	// the bank gives back 1999 of receipt-7
	// [charge#0] <nil>
	// [charge#0] <nil>
}

// Plan says what stands in the way, and then what Run would undo. It changes
// nothing.
func ExamplePlan() {
	ctx := context.Background()
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, order, 1999, workflow.Store(store), workflow.RunIDOf("order-42")); err != nil {
		log.Fatal(err)
	}
	charge, _ := undo.Undoable(Charge{})
	actions := []undo.Action{charge}

	_, err := undo.Plan(ctx, store, "order-42", actions)
	var open *undo.NotCoveredError
	if errors.As(err, &open) {
		fmt.Println("no undo for", open.Keys)
	}

	// Nobody minds the mail.
	plan, err := undo.Plan(ctx, store, "order-42", actions, undo.Skip("mail#0"))
	if err != nil {
		log.Fatal(err)
	}
	for _, e := range plan.Effects {
		fmt.Println("would undo", e.Key, "of", e.Action)
	}
	// Output:
	// the bank takes 1999
	// the mail is sent
	// no undo for [mail#0]
	// would undo charge#0 of card.charge
}
