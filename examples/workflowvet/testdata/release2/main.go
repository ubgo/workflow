// Command release2 is the next one, with another type for the amount.
package main

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
)

// snippet:type
type Receipt struct {
	ID    string `json:"id"`
	Cents string `json:"cents"`
}

// snippet:end

var Paid = workflow.NewSignal[string]("paid")

var Bill = workflow.Define("bill", func(ctx workflow.Ctx, order string) (Receipt, error) {
	r, err := workflow.Run(ctx, "write", func(context.Context) (Receipt, error) { return Receipt{ID: order}, nil })
	if err != nil {
		return r, err
	}
	_, err = workflow.Wait(ctx, "paid", Paid)
	return r, err
}, workflow.Accepts(Paid))

func main() { fmt.Println(Bill.Name()) }
