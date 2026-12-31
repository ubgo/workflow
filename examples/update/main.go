// Command update asks a running cart for its new total. It is the code of
// docs/libraries/update.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/update"
)

// snippet:flow
// Item is what a customer puts into the cart.
type Item struct {
	Name  string `json:"name"`
	Cents int    `json:"cents"`
}

var (
	// Add is a question: put this in, and what is the total now?
	Add = workflow.NewSignal[update.Request[Item]]("add")
	Pay = workflow.NewSignal[string]("pay")
)

var Cart = workflow.Define("cart", func(ctx workflow.Ctx, customer string) (int, error) {
	total, paid := 0, false
	for !paid {
		_, err := workflow.Select(ctx, "next",
			workflow.On(Add, func(ctx workflow.Ctx, r update.Request[Item]) (int, error) {
				sum, err := update.Reply(ctx, r, func(_ context.Context, it Item) (int, error) {
					if it.Cents <= 0 {
						return 0, errors.New(it.Name + " has no price")
					}
					return total + it.Cents, nil
				})
				if err == nil {
					total = sum
				}
				return total, nil // a refused item does not end the cart
			}),
			workflow.On(Pay, func(workflow.Ctx, string) (int, error) { paid = true; return total, nil }),
		)
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}, workflow.Accepts(Add, Pay))

// snippet:end

func run(ctx context.Context, w io.Writer) error {
	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(Cart); err != nil {
		return err
	}
	ctx, stop := context.WithCancelCause(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); stop(worker.Start(ctx)) }()
	defer func() { stop(nil); <-ended }()

	cart, err := Cart.Start(ctx, eng, "alice")
	if err != nil {
		return err
	}
	// snippet:ask
	ask := func(it Item) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		total, err := update.Ask[Item, int](ctx, history.Of(eng), cart.Ref(), Add, it)
		switch {
		case errors.Is(err, update.ErrReplyFailed):
			fmt.Fprintln(w, it.Name, "was refused")
		case errors.Is(err, update.ErrNoReply):
			fmt.Fprintln(w, "the cart gave no answer: look at it first")
		case err != nil:
			fmt.Fprintln(w, "no answer yet:", err) // it may still be added
		default:
			fmt.Fprintf(w, "%s is in, the total is %d.%02d\n", it.Name, total/100, total%100)
		}
	}
	// snippet:end
	ask(Item{Name: "lamp", Cents: 4000})
	ask(Item{Name: "chair", Cents: 2550})
	ask(Item{Name: "gift"})
	if err := workflow.Send(ctx, eng, cart.Ref(), Pay, "card"); err != nil {
		return err
	}
	total, err := cart.Result(ctx)
	fmt.Fprintf(w, "paid %d.%02d\n", total/100, total%100)
	ask(Item{Name: "table", Cents: 9000})
	return err
}

func main() {
	if err := errors.Join(run(context.Background(), os.Stdout), busy(context.Background(), os.Stdout)); err != nil {
		log.Fatal(err)
	}
}
