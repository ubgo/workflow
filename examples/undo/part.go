package main

import (
	"context"
	"fmt"
	"io"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// bank knows how much of each charge the hotel still has.
type bank map[string]int

func (b bank) giveBack(_, receipt string, euros int) error {
	b[receipt] -= euros
	return request("", "bank: gave back %d EUR of %s, the hotel has %d\n", euros, receipt, b[receipt])
}

// snippet:part-actions
// Room charges a card for a room.
type Room struct{ bank bank }

// Undo gives back what is left of the charge, and not what was charged.
func (r Room) Undo(ctx context.Context, _ int, receipt string) error {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return errNoKey
	}
	left := r.bank[receipt]
	if left == 0 { // also when a try before this one gave it back, and its answer was lost
		return nil
	}
	return r.bank.giveBack(key, receipt, left)
}

// Part is a refund of a part of a charge.
type Part struct {
	Receipt string `json:"receipt"`
	Euros   int    `json:"euros"`
}

// PartRefund gives a part back.
type PartRefund struct{ bank bank }

// Undo does nothing: the customer keeps this part, and Room gives back the rest.
func (PartRefund) Undo(context.Context, Part, string) error { return nil }

// snippet:end

func (Room) Name() string  { return "room.charge" }
func (Room) Keyed() bool   { return true }
func (Room) CanUndo() bool { return true }

// Run implements workflow.Action. It returns the bank's receipt.
func (r Room) Run(ctx context.Context, euros int) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errNoKey
	}
	r.bank["receipt-8"] = euros
	return "receipt-8", request(key, "bank: took %d EUR\n", euros)
}

func (PartRefund) Name() string  { return "room.part-refund" }
func (PartRefund) Keyed() bool   { return true }
func (PartRefund) CanUndo() bool { return true }

// Run implements workflow.Action.
func (p PartRefund) Run(ctx context.Context, in Part) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errNoKey
	}
	return "refund-8", p.bank.giveBack(key, in.Receipt, in.Euros)
}

// part runs a stay that was cancelled late, twice, and gives all of it back: once with
// the refund of the half linked to the charge, which is wrong, and once without.
func part(ctx context.Context, w io.Writer, store journal.InlineStore) error {
	for _, linked := range []bool{true, false} {
		b := bank{}
		// snippet:part-flow
		stay := workflow.Define("hotel.stay", func(ctx workflow.Ctx, euros int) (string, error) {
			receipt, err := workflow.Do(ctx, "charge", Room{b}, euros)
			if err != nil {
				return "", err
			}
			// ... the guest cancels late, and gets half of it back
			half := Part{Receipt: receipt, Euros: euros / 2}
			if linked { // wrong: this says that all of it is back
				charge, _ := workflow.LastCall(ctx)
				return workflow.Do(workflow.Compensating(ctx, charge), "refund", PartRefund{b}, half)
			}
			return workflow.Do(ctx, "refund", PartRefund{b}, half) // right: an ordinary call
		})
		// snippet:end
		id := workflow.RunID(fmt.Sprintf("stay-linked-%v", linked))
		fmt.Fprintln(w, "-- the refund is linked:", linked)
		if _, err := workflow.RunInline(ctx, stay, 100, workflow.Store(store), workflow.RunIDOf(id)); err != nil {
			return err
		}
		room, _ := undo.Undoable(Room{b})
		refund, _ := undo.Undoable(PartRefund{b})
		// snippet:part-run
		done, err := undo.Run(ctx, store, id, []undo.Action{room, refund})
		if err != nil {
			return err
		}
		fmt.Fprintln(w, "undone:", done.Undone)
		for _, g := range done.GivenBack {
			fmt.Fprintln(w, "the flow gave back", g.Key, "itself, by", g.By)
		}
		// snippet:end
	}
	return nil
}
