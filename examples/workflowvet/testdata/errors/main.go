// Command errors has two mistakes that cost nothing today. It compiles.
package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/ubgo/workflow"
)

// Card charges a card.
type Card struct{}

func (Card) Name() string { return "card.charge" }
func (Card) Keyed() bool  { return true }

func (Card) Run(ctx context.Context, id uuid.NullUUID) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("card.charge: called outside a flow, so there is no key")
	}
	return charge(key, id.UUID.String())
}

// charge stands for the request to the bank.
func charge(_, id string) (string, error) { return id, nil }

var Parcel = workflow.Define("parcel", func(ctx workflow.Ctx, id string) (string, error) {
	return workflow.Run(ctx, "pack", func(context.Context) (string, error) { return id, nil })
})

// snippet:flow
var Order = workflow.Define("order", func(ctx workflow.Ctx, id uuid.NullUUID) (string, error) {
	if _, err := workflow.Do(ctx, "charge", Card{}, id); err != nil { // the type of another module
		return "", err
	}
	if _, err := workflow.Spawn(ctx, "parcels", Parcel, []string{"lamp", "bulb"}); err != nil { // nobody waits for it
		return "", err
	}
	return "ordered", nil
})

// snippet:end

func main() { fmt.Println(Order.Name(), Parcel.Name()) }
