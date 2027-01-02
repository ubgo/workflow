package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// Money is one amount that moves between the bank account of the seed bank and a person.
type Money struct {
	Account string `json:"account" workflow:"required"`
	Cents   int    `json:"cents" workflow:"required"`
	Group   string `json:"group"` // the id of the sale or the lot, kept in the bank's books
	Party   string `json:"party"` // the id of the farm or the buyer
	Round   int    `json:"round"` // sets a second payment of one amount apart
	// Tell is the sale that wants to hear how a charge ended; the zero ref: nobody.
	Tell workflow.RunRef `json:"tell,omitzero"`
	// Ref is given to the bank, which calls us with it. The flow fills it in with its own id.
	Ref string `json:"ref,omitempty"`
}

// Paid is how it ended. A refusal is a result and no failure, so it stops nobody else.
type Paid struct {
	Party   string `json:"party"`
	ID      string `json:"id,omitempty"`
	Refused bool   `json:"refused,omitempty"`
}

// GiveBack gives back a part of a charge; Cents 0 is all that is left of it.
type GiveBack struct {
	Charge string `json:"charge" workflow:"required"`
	Cents  int    `json:"cents"`
	Group  string `json:"group"`
	Party  string `json:"party"`
}

var errNoKey = errors.New("called outside a flow, so there is no key")

// giveBackAll is the undo of a payment or a charge: the bank gives back what is left of it.
// So it is right too after a flow gave back a part, or the bank refused the payment later.
func giveBackAll(ctx context.Context, b *Bank, in Money, out Receipt) error {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return errNoKey
	}
	_, err := b.send(ctx, request{Key: key, Kind: "back", Of: out.ID, Group: in.Group, Party: in.Party})
	return err
}

// payAction sends money to an account.
type payAction struct{ b *Bank }

func (payAction) Name() string  { return "bank.pay" }
func (payAction) Keyed() bool   { return true }
func (payAction) CanUndo() bool { return true }
func (p payAction) Run(ctx context.Context, in Money) (Receipt, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return Receipt{}, errNoKey
	}
	return p.b.send(ctx, request{Key: key, Kind: "pay", Account: in.Account, Cents: in.Cents, Group: in.Group, Party: in.Party, Ref: in.Ref})
}
func (p payAction) Undo(ctx context.Context, in Money, out Receipt) error {
	return giveBackAll(ctx, p.b, in, out)
}

// takeAction takes money from an account.
type takeAction struct{ b *Bank }

func (takeAction) Name() string  { return "bank.take" }
func (takeAction) Keyed() bool   { return true }
func (takeAction) CanUndo() bool { return true }
func (t takeAction) Run(ctx context.Context, in Money) (Receipt, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return Receipt{}, errNoKey
	}
	return t.b.send(ctx, request{Key: key, Kind: "take", Account: in.Account, Cents: in.Cents, Group: in.Group, Party: in.Party, Ref: in.Ref})
}
func (t takeAction) Undo(ctx context.Context, in Money, out Receipt) error {
	return giveBackAll(ctx, t.b, in, out)
}

// giveBackAction gives back a charge or a part of it. Its own undo does nothing: the undo of
// the charge gives back what is left.
type giveBackAction struct{ b *Bank }

func (giveBackAction) Name() string  { return "bank.give-back" }
func (giveBackAction) Keyed() bool   { return true }
func (giveBackAction) CanUndo() bool { return true }
func (g giveBackAction) Run(ctx context.Context, in GiveBack) (Receipt, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return Receipt{}, errNoKey
	}
	return g.b.send(ctx, request{Key: key, Kind: "back", Of: in.Charge, Cents: in.Cents, Group: in.Group, Party: in.Party})
}
func (giveBackAction) Undo(context.Context, GiveBack, Receipt) error { return nil }

// stateAction asks the bank how a payment stands.
type stateAction struct{ b *Bank }

func (stateAction) Name() string                                         { return "bank.state" }
func (stateAction) ReadOnly() bool                                       { return true }
func (s stateAction) Run(ctx context.Context, id string) (string, error) { return s.b.State(ctx, id) }

// undoActions are what package undo may give back.
func (a *App) undoActions() []undo.Action {
	var out []undo.Action
	for _, make := range []func() (undo.Action, bool){
		func() (undo.Action, bool) { return undo.Undoable(payAction{a.bank}) },
		func() (undo.Action, bool) { return undo.Undoable(takeAction{a.bank}) },
		func() (undo.Action, bool) { return undo.Undoable(giveBackAction{a.bank}) },
	} {
		if act, ok := make(); ok {
			out = append(out, act)
		}
	}
	return out
}

// runPay pays an account and waits while the bank holds the payment back.
func (a *App) runPay(ctx workflow.Ctx, in Money) (Paid, error) {
	in.Ref = string(workflow.Info(ctx).Ref.ID)
	rec, err := workflow.Do(ctx, "pay", payAction{a.bank}, in)
	if workflow.IsPermanent(err) {
		return Paid{Party: in.Party, Refused: true}, nil
	}
	if err != nil {
		return Paid{}, err
	}
	for state := "held"; rec.Held; {
		// The bank calls us. When its call got lost, we ask after some days.
		state, err = workflow.Select(ctx, "held",
			workflow.On(bankNews, func(_ workflow.Ctx, n BankNews) (string, error) {
				switch {
				case n.Payment != rec.ID:
					return "held", nil
				case n.OK:
					return "done", nil
				}
				return "refused", nil
			}),
			workflow.OnTimeout(3*day, func(ctx workflow.Ctx) (string, error) {
				return workflow.Do(ctx, "ask", stateAction{a.bank}, rec.ID)
			}))
		if err != nil {
			return Paid{}, err
		}
		if state == "refused" {
			return Paid{Party: in.Party, Refused: true}, nil
		}
		rec.Held = state == "held"
	}
	return Paid{Party: in.Party, ID: rec.ID}, nil
}

// runTake takes money, and tells the sale that asked for it.
func (a *App) runTake(ctx workflow.Ctx, in Money) (Paid, error) {
	out := Paid{Party: in.Party}
	rec, err := workflow.Do(ctx, "take", takeAction{a.bank}, in)
	switch {
	case workflow.IsPermanent(err):
		out.Refused = true
	case err != nil:
		return Paid{}, err
	}
	out.ID = rec.ID
	if in.Tell.ID == "" {
		return out, nil
	}
	_, err = workflow.Do(ctx, "tell", tell[Paid]{a, paidUp}, message[Paid]{in.Tell, out}, own)
	return out, err
}

// runRefund gives money back to a buyer. Its limit makes it one at a time.
func (a *App) runRefund(ctx workflow.Ctx, in GiveBack) (Paid, error) {
	rec, err := workflow.Do(ctx, "give-back", giveBackAction{a.bank}, in)
	if workflow.IsPermanent(err) {
		return Paid{Party: in.Party, Refused: true}, nil
	}
	return Paid{Party: in.Party, ID: rec.ID}, err
}

// message is a signal from one run to another.
type message[T any] struct {
	To    workflow.RunRef `json:"to"`
	Value T               `json:"value"`
}

// tell sends a signal as an action. There is nothing to take back of it, and a run that has
// ended does not need to hear.
type tell[T any] struct {
	a   *App
	sig workflow.Signal[T]
}

func (t tell[T]) Name() string { return "tell." + t.sig.Name() }
func (tell[T]) NoEffect() bool { return true }
func (t tell[T]) Run(ctx context.Context, m message[T]) (bool, error) {
	err := workflow.Send(ctx, t.a.eng, m.To, t.sig, m.Value)
	if errors.Is(err, workflow.ErrRunEnded) || errors.Is(err, workflow.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("tell %s: %w", t.sig.Name(), err)
	}
	return true, nil
}
