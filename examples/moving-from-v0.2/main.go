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
func Welcome(s *Shop) workflow.Flow[Customer, string] {
	return workflow.Define("welcome", func(ctx workflow.Ctx, c Customer) (string, error) {
		return s.Mail(ctx, c.Email, "welcome")
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Initial: time.Minute, Max: time.Minute}))
}

// snippet:end

// snippet:step
// Step makes an action of a step function written for v0.2.
type Step[In any] struct {
	name  string
	keyed bool // run sends workflow.CallKey to its provider
	run   func(ctx context.Context, in In) (string, error)
}

func (s Step[In]) Name() string                                   { return s.name }
func (s Step[In]) Keyed() bool                                    { return s.keyed }
func (s Step[In]) Run(ctx context.Context, in In) (string, error) { return s.run(ctx, in) }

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
	charge := Step[Order]{name: "shop.charge", keyed: true, run: func(ctx context.Context, o Order) (string, error) {
		key, _ := workflow.CallKey(ctx)
		return s.Charge(ctx, key, o.Cents)
	}}
	ship := Step[Paid]{name: "shop.ship", run: func(ctx context.Context, p Paid) (string, error) {
		return s.Ship(ctx, p.Order, p.Charge)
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
	pay := Step[RefundRequest]{name: "shop.payback", keyed: true, run: func(ctx context.Context, r RefundRequest) (string, error) {
		key, _ := workflow.CallKey(ctx)
		return s.PayBack(ctx, key, r.Cents)
	}}
	tell := Step[string]{name: "shop.tell-desk", run: func(ctx context.Context, text string) (string, error) {
		return s.Mail(ctx, "desk@example.com", text)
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
