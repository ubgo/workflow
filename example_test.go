package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

type Order struct {
	ID    string
	Cents int
}

// Charge takes the money for an order.
type Charge struct{}

func (Charge) Name() string { return "payments.charge" }
func (Charge) Keyed() bool  { return true } // Run sends its CallKey

// Run may be called again, after a crash or a failed try. The key is the same
// each time, so the payment provider sees that it has done this already.
func (Charge) Run(ctx context.Context, o Order) (string, error) {
	key, _ := workflow.CallKey(ctx)
	return pay(key, o.Cents)
}

// pay stands for the provider's API, which takes the money once for each key.
func pay(_ string, cents int) (string, error) {
	return fmt.Sprintf("paid %d cents", cents), nil
}

// A flow is a Go function with a name. What changes something outside, such as
// a charge or a mail, is an action called with Do. What only reads can be a Run.
// RunInline runs the flow here and now, with no database and no worker: that is
// enough for a test, a script or a command.
func Example() {
	buy := workflow.Define("order.buy", func(ctx workflow.Ctx, o Order) (string, error) {
		payment, err := workflow.Do(ctx, "charge", Charge{}, o)
		if err != nil {
			return "", err
		}
		day, err := workflow.Run(ctx, "delivery", func(context.Context) (string, error) {
			return "friday", nil // look into the courier's timetable here
		})
		return payment + ", comes on " + day, err
	})

	result, err := workflow.RunInline(context.Background(), buy, Order{ID: "order-42", Cents: 1999})
	fmt.Println(result, err)
	// Output: paid 1999 cents, comes on friday <nil>
}

// A flow stops until a person decides. On an engine the answer comes from Send,
// days later if need be; here the option Answers gives it.
func ExampleWait() {
	type Decision struct {
		By string
		OK bool
	}
	decided := workflow.NewSignal[Decision]("decided")
	refund := workflow.Define("refund.decide", func(ctx workflow.Ctx, cents int) (string, error) {
		d, err := workflow.Wait(ctx, "manager", decided, workflow.Timeout(72*time.Hour))
		switch {
		case errors.Is(err, workflow.ErrTimeout):
			return "refused: nobody answered in three days", nil
		case err != nil:
			return "", err
		case !d.OK:
			return "refused by " + d.By, nil
		}
		return fmt.Sprintf("a refund of %d cents, approved by %s", cents, d.By), nil
	}, workflow.Accepts(decided))

	answer := func(_ context.Context, w workflow.Waiting) ([]byte, error) {
		fmt.Println("waits for:", w.Signal)
		return []byte(`{"By": "alice", "OK": true}`), nil
	}
	result, err := workflow.RunInline(context.Background(), refund, 500, workflow.Answers(answer))
	fmt.Println(result, err)
	// Output:
	// waits for: decided
	// a refund of 500 cents, approved by alice <nil>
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
