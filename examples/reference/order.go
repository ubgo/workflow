package reference

import (
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
)

// ErrNoCourier is a refusal the flow's callers recognise.
var ErrNoCourier = errors.New("no courier today")

// Errors are the errors that survive the journal.
var Errors = workflow.NewErrorCodes().MustRegister("courier/none", ErrNoCourier)

// Order is what a customer bought.
type Order struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

// Receipt is what the customer gets.
type Receipt struct {
	Charge string `json:"charge"`
	Label  string `json:"label"`
}

type (
	chargeInput  struct{ Order, Charge string }
	reserveInput struct{ Order string }
)

// PlaceOrder charges, reserves the stock and books a courier. When a step
// fails, what was done is undone, newest first, and each undo names the call
// it undoes: a reset then never keeps a charge whose refund it forgets.
//
// Only a clear no is undone. When nobody knows whether the courier was booked, the
// parcel may be on its way: the run fails, and a person asks, or resets it from that
// call, which then sends its old key.
func PlaceOrder(s *Shop) workflow.Flow[Order, Receipt] {
	id := func(prefix string) func(chargeInput, int) string {
		return func(_ chargeInput, n int) string { return fmt.Sprintf("%s_%d", prefix, n) }
	}
	charge := service(s, "payments.charge", func(o Order, n int) string { return fmt.Sprintf("ch_%s_%d", o.ID, n) })
	refund := service(s, "payments.refund", id("re"))
	reserve := service(s, "stock.reserve", func(reserveInput, int) bool { return true })
	release := service(s, "stock.release", func(reserveInput, int) bool { return true })
	book := service(s, "courier.book", func(_ reserveInput, n int) string { return fmt.Sprintf("label_%d", n) })

	return workflow.Define("order.place", func(ctx workflow.Ctx, o Order) (Receipt, error) {
		var undo undoStack
		ch, err := workflow.Do(ctx, "charge", charge, o, inTime)
		if err != nil {
			return Receipt{}, err // nothing to undo yet
		}
		undo.add(ctx, func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "refund", refund, chargeInput{Order: o.ID, Charge: ch}, inTime, owed)
			return err
		})
		if _, err := workflow.Do(ctx, "reserve", reserve, reserveInput{Order: o.ID}, inTime); err != nil {
			return Receipt{}, undo.after(ctx, err)
		}
		undo.add(ctx, func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "release", release, reserveInput{Order: o.ID}, inTime, owed)
			return err
		})
		label, err := workflow.Do(ctx, "courier", book, reserveInput{Order: o.ID}, inTime, workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second}))
		if err != nil {
			return Receipt{}, undo.after(ctx, err)
		}
		return Receipt{Charge: ch, Label: label}, nil
	})
}

// owed is for what gives something back: it is owed until it is done.
var owed = workflow.Retry(workflow.RetryPolicy{Attempts: 10, Initial: time.Second, Max: 5 * time.Minute})

// undoStack is a small saga: what to do, newest first, when a later step
// fails.
type undoStack struct {
	steps []func(workflow.Ctx) error
	calls []workflow.CallRef
}

// add registers the undo of the call just made.
func (u *undoStack) add(ctx workflow.Ctx, step func(workflow.Ctx) error) {
	call, _ := workflow.LastCall(ctx)
	u.steps, u.calls = append(u.steps, step), append(u.calls, call)
}

// after is run for a clear no. Any other failure is returned as it is.
func (u *undoStack) after(ctx workflow.Ctx, cause error) error {
	if !workflow.IsPermanent(cause) {
		return cause
	}
	return u.run(ctx, cause)
}

// run undoes everything and returns the failure that started it, joined with
// any undo that failed. It goes one by one: while one is tried again, for some ten minutes
// here (owed), those after it wait. Where that is too long, give each a branch of
// workflow.Go, as giveBack of examples/recovery does.
func (u *undoStack) run(ctx workflow.Ctx, cause error) error {
	for i := len(u.steps) - 1; i >= 0; i-- {
		if err := u.steps[i](workflow.Compensating(ctx, u.calls[i])); err != nil {
			cause = errors.Join(cause, err) // the others are still owed
		}
	}
	return cause
}
