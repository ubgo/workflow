package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

// A flow is a Go function with a name. RunInline runs it here and now, with no
// database and no worker: that is enough for a test, a script or a command.
func Example() {
	type Order struct {
		ID    string
		Cents int
	}
	ship := workflow.Define("order.ship", func(ctx workflow.Ctx, o Order) (string, error) {
		payment, err := workflow.Run(ctx, "charge", func(context.Context) (string, error) {
			return fmt.Sprintf("payment of %d cents", o.Cents), nil // call the payment provider here
		})
		if err != nil {
			return "", err
		}
		label, err := workflow.Run(ctx, "label", func(context.Context) (string, error) {
			return "label for " + o.ID, nil // and the courier here
		})
		return payment + ", " + label, err
	})

	result, err := workflow.RunInline(context.Background(), ship, Order{ID: "order-42", Cents: 1999})
	fmt.Println(result, err)
	// Output: payment of 1999 cents, label for order-42 <nil>
}

// A flow stops until a person decides. On an engine the answer comes from Send,
// days later if need be; here the option Answers gives it.
func ExampleWait() {
	type Decision struct {
		By string
		OK bool
	}
	decided := workflow.NewSignal[Decision]("decided")
	refund := workflow.Define("refund", func(ctx workflow.Ctx, cents int) (string, error) {
		d, err := workflow.Wait(ctx, "manager", decided, workflow.Timeout(72*time.Hour))
		switch {
		case errors.Is(err, workflow.ErrTimeout):
			return "refused: nobody answered in three days", nil
		case err != nil:
			return "", err
		case !d.OK:
			return "refused by " + d.By, nil
		}
		return fmt.Sprintf("%d cents given back, approved by %s", cents, d.By), nil
	}, workflow.Accepts(decided))

	answer := func(_ context.Context, w workflow.Waiting) ([]byte, error) {
		fmt.Println("waits for:", w.Signal)
		return []byte(`{"By": "alice", "OK": true}`), nil
	}
	result, err := workflow.RunInline(context.Background(), refund, 500, workflow.Answers(answer))
	fmt.Println(result, err)
	// Output:
	// waits for: decided
	// 500 cents given back, approved by alice <nil>
}

// A call that fails is tried again, each time after a longer pause. The fake
// clock jumps over the pauses, so a test does not wait for them.
func ExampleRetry() {
	tries := 0
	price := workflow.Define("price", func(ctx workflow.Ctx, item string) (int, error) {
		return workflow.Run(ctx, "ask", func(context.Context) (int, error) {
			if tries++; tries < 3 {
				return 0, errors.New("the shop does not answer")
			}
			return 1999, nil
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second, Max: time.Minute}))
	})

	start := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	clk := clock.NewFake(start)
	cents, err := workflow.RunInline(context.Background(), price, "lamp", workflow.Clock(clk))
	fmt.Println(cents, err)
	fmt.Println(tries, "tries in", clk.Now().Sub(start))
	// Output:
	// 1999 <nil>
	// 3 tries in 3s
}
