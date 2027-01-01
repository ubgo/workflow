// Command moving-from-v0.2 is an app of three v0.2 workflows after its move to
// v0.3. The app before the move is in testdata/v02, and both print the same.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

type Customer struct {
	Email string `json:"email"`
}

// snippet:job
var errNoKey = errors.New("called outside a flow, so there is no key")

func Welcome(s *Shop) workflow.Flow[Customer, string] {
	return workflow.Define("welcome", func(ctx workflow.Ctx, c Customer) (string, error) {
		key, ok := workflow.CallKey(ctx) // the job's one key
		if !ok {
			return "", errNoKey
		}
		return s.Mail(ctx, key, c.Email, "welcome")
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Initial: time.Minute, Max: time.Minute}))
}

// snippet:end

// snippet:step
// Step makes an action of a step function written for v0.2.
type Step[In, Out any] struct {
	name  string
	keyed bool // run sends workflow.CallKey to its provider
	run   func(ctx context.Context, in In) (Out, error)
}

func (s Step[In, Out]) Name() string                                { return s.name }
func (s Step[In, Out]) Keyed() bool                                 { return s.keyed }
func (s Step[In, Out]) Run(ctx context.Context, in In) (Out, error) { return s.run(ctx, in) }

// snippet:end

// snippet:steps
type Order struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

type Paid struct {
	Order  string `json:"order"`
	Charge string `json:"charge"`
}

func Checkout(s *Shop) workflow.Flow[Order, string] {
	charge := Step[Order, string]{name: "shop.charge", keyed: true, run: func(ctx context.Context, o Order) (string, error) {
		key, ok := workflow.CallKey(ctx)
		if !ok {
			return "", errNoKey
		}
		return s.Charge(ctx, key, o.Cents)
	}}
	ship := Step[Paid, string]{name: "shop.ship", keyed: true, run: func(ctx context.Context, p Paid) (string, error) {
		key, ok := workflow.CallKey(ctx)
		if !ok {
			return "", errNoKey
		}
		return s.Ship(ctx, key, p.Order, p.Charge)
	}}
	return workflow.Define("checkout", func(ctx workflow.Ctx, o Order) (string, error) {
		id, err := workflow.Do(ctx, "charge", charge, o)
		if err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, Paid{Order: o.ID, Charge: id})
	}, workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Minute, Max: time.Minute}))
}

// snippet:end

// snippet:handler
// OrTell gives a flow's body what OnFailure was in v0.2: one place for the
// failure of any call in it. The run still ends as failed. The letter is a Run and
// not a Do: when the run is reset and fails once more with the same words, a Do
// would send its old key, and the desk would hear of it only the first time.
func OrTell[In any](s *Shop, body func(workflow.Ctx, In) (string, error)) func(workflow.Ctx, In) (string, error) {
	return func(ctx workflow.Ctx, in In) (string, error) {
		out, err := body(ctx, in)
		if err != nil {
			_, untold := workflow.Run(ctx, "tell", func(ctx context.Context) (string, error) {
				key, ok := workflow.CallKey(ctx)
				if !ok {
					return "", errNoKey
				}
				return s.Mail(ctx, key, "desk@example.com", "this went wrong: "+err.Error())
			})
			return "", errors.Join(err, untold)
		}
		return out, nil
	}
}

// snippet:end

// snippet:wait
type RefundRequest struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

var Decided = workflow.NewSignal[Decision]("refund.decided")

func Refund(s *Shop) workflow.Flow[RefundRequest, string] {
	pay := Step[RefundRequest, string]{name: "shop.payback", keyed: true, run: func(ctx context.Context, r RefundRequest) (string, error) {
		key, ok := workflow.CallKey(ctx)
		if !ok {
			return "", errNoKey
		}
		return s.PayBack(ctx, key, r.Cents)
	}}
	tell := Step[string, string]{name: "shop.tell-desk", keyed: true, run: func(ctx context.Context, text string) (string, error) {
		key, ok := workflow.CallKey(ctx)
		if !ok {
			return "", errNoKey
		}
		return s.Mail(ctx, key, "desk@example.com", text)
	}}
	return workflow.Define("refund", func(ctx workflow.Ctx, r RefundRequest) (string, error) {
		d, err := workflow.Wait(ctx, "approval", Decided, workflow.Timeout(72*time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			_, err := workflow.Do(ctx, "tell", tell, "no refund for "+r.ID)
			return "nobody answered", err
		}
		if err != nil {
			return "", err
		}
		if !d.Approved {
			return "refused by " + d.By, nil
		}
		return workflow.Do(ctx, "pay", pay, r)
	}, workflow.Accepts(Decided))
}

// snippet:end

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "moving-from-v0.2:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, w io.Writer) error {
	s := &Shop{w: w, busy: map[string]int{"mail": 2, "courier": 1}}
	yes := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
		return json.Marshal(Decision{Approved: true, By: "maria"})
	})
	return errors.Join(
		start(ctx, w, Welcome(s), Customer{"alice@example.com"}),
		start(ctx, w, Checkout(s), Order{"o-1", 900}),
		start(ctx, w, Refund(s), RefundRequest{"r-1", 900}, yes),
		start(ctx, w, Refund(s), RefundRequest{"r-2", 500}),
	)
}

// start runs a flow on a clock that jumps, so no wait and no delay is real.
func start[In any](ctx context.Context, w io.Writer, fl workflow.Flow[In, string], in In, opts ...workflow.InlineOption) error {
	fmt.Fprintf(w, "%s:\n", fl.Name())
	fake := clock.NewFake(time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC))
	out, err := workflow.RunInline(ctx, fl, in, append(opts, workflow.Clock(fake))...)
	if err == nil {
		fmt.Fprintf(w, "  result %s\n", out)
	}
	return err
}
