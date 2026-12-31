package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
)

// snippet:charge-input
// ChargeInput is one payment: what makes this request this request.
type ChargeInput struct {
	Order string `json:"order"`
	Card  string `json:"card"` // the provider's token for a card, never its number
	Cents int64  `json:"cents"`
}

// snippet:end

// snippet:charge
type Charge struct {
	p         *provider
	statement string // from your config: what Alice reads on her card statement
}

func (Charge) Name() string { return "payments.charge" }
func (Charge) Keyed() bool  { return true }

func (c Charge) Run(ctx context.Context, in ChargeInput) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	id, err := c.p.createCharge(key, chargeParams{
		Order: in.Order, Reference: key, Card: in.Card, Cents: in.Cents, Statement: c.statement,
	})
	if err != nil {
		return settle(err, func() (string, bool, error) { return c.find(in.Order, key) })
	}
	return id, nil
}

// find looks for the charge that this very request made.
func (c Charge) find(order, key string) (string, bool, error) {
	charges, err := c.p.chargesOf(order)
	for _, ch := range charges {
		if ch.Reference != key {
			continue // another request's
		}
		switch ch.Status {
		case "paid", "pending":
			return ch.ID, true, nil // what the lost reply would have said
		case "declined":
		default: // refunded, bounced, or new to us
			return "", false, fmt.Errorf("%s is %s: a person must look", ch.ID, ch.Status)
		}
	}
	return "", false, err
}

// snippet:end

// snippet:settle
// settle says what an error of the provider means. look asks the provider
// whether the work was done all the same.
func settle(err error, look func() (id string, found bool, err error)) (string, error) {
	var api *apiError
	if !errors.As(err, &api) {
		return "", err // no answer came: nobody knows
	}
	if api.Status == 429 {
		return "", workflow.RetryAfter(api.RetryAfter, err)
	}
	id, found, lookErr := look()
	switch {
	case lookErr == nil && found:
		return id, nil // it was done
	case lookErr != nil:
		return "", errors.Join(err, lookErr) // could not look, or not understood
	case api.Code == codeAlreadyRefunded, api.Code == codeKeyReused:
		return "", err // an earlier request may still be at work
	case api.Replayed, api.Status == 400, api.Status == 402:
		return "", workflow.Permanent(err) // a clear no: this request is over, and did nothing
	}
	return "", err // not understood: nobody knows
}

// snippet:end

// snippet:late
// LateCharge is a Charge that is safe days later too: it looks before it asks.
type LateCharge struct{ Charge }

func (c LateCharge) Run(ctx context.Context, in ChargeInput) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	id, found, err := c.find(in.Order, key)
	if err != nil || found {
		return id, err
	}
	return c.Charge.Run(ctx, in)
}

// snippet:end

// snippet:refund
// RefundInput names the charge to give back, all of it.
type RefundInput struct {
	Order  string `json:"order"`
	Charge string `json:"charge"`
	Cents  int64  `json:"cents"` // what was paid
}

type Refund struct{ p *provider }

func (Refund) Name() string { return "payments.refund" }
func (Refund) Keyed() bool  { return true }

func (r Refund) Run(ctx context.Context, in RefundInput) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.refund: called outside a flow, so there is no key")
	}
	id, err := r.p.createRefund(key, refundParams{Charge: in.Charge})
	if err != nil {
		return settle(err, func() (string, bool, error) { return r.find(in) })
	}
	return id, nil
}

// find reports whether all of the money is back, whoever sent it.
func (r Refund) find(in RefundInput) (id string, all bool, err error) {
	refunds, err := r.p.refundsOf(in.Charge)
	var back int64
	for _, re := range refunds {
		id, back = re.ID, back+re.Cents
	}
	return id, back >= in.Cents, err
}

// snippet:end
